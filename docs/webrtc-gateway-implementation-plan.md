---
cursor:
  subagentId: "bc-361837d8-f04b-53d9-aad9-934baf539573"
---

# 自研 WebRTC 接入网关（Go + 声网 Golang Server SDK）实现方案

> **关联文档**
> - 可行性评估：`/cursor/stores/bc-a0107d3c-e03b-4ae1-8f6d-e1f7327240a9/docs/agora-h5-relay-feasibility.md`
> - 配套客户端方案：`/cursor/stores/bc-a0107d3c-e03b-4ae1-8f6d-e1f7327240a9/docs/h5-client-sdk-implementation-plan.md`

---

## 一、方案定位与技术决策

### 1.1 核心目标与技术栈选定

为兼顾研发效率、可维护性与安全合规边界，服务端确定采用 **Go 语言（Go 1.22+）+ `pion/webrtc/v4` + 声网官方 `Agora-Golang-Server-SDK`（`v2.4.22+`）** 构建自研 WebRTC 直连接入网关，核心约束如下：

1. **浏览器直连网关，无独立 SFU 中继**：H5 浏览器通过原生 `RTCPeerConnection` 直接连入本 Go 网关（ICE + DTLS-SRTP），不经过 LiveKit / mediasoup / Janus 等第三方 SFU。
2. **频道密钥与声网完全隔离**：声网频道加密密钥（`EncryptionKey`）与派生盐（`EncryptionKdfSalt`）仅在业务 KMS、Native 客户端及本 Go 网关进程内存中使用，绝不上传至声网任何服务器，也不下发至 H5 浏览器。
3. **大幅降低自研复杂度（Go 生态红利）**：直接复用 `pion/webrtc/v4` 内置的 **单端口 UDP 复用（ICE UDPMux）**、**NACK 自动重传收发拦截器**、**TWCC 拥塞控制拦截器**、**H.264/VP8/Opus 标准 RTP 解封包器**，以及声网 Go SDK v2 封装好的高层连接接口（`PushVideoEncodedData` / `PushAudioEncodedData`），省去约 60% 的底层网络与 RTP 协议栈手写工作量。
4. **原生互通与低开销转发**：视频链路走 **编码帧零转码直通（H.264 / VP8）**，音频链路走 **上行 Opus 直通 + 下行 10ms PCM 经 `libopus` 轻转编码**，与 iOS / Android / Windows / macOS 声网 Native SDK 无缝双向互通。

### 1.2 总体架构图（Go 1:1 会话直连桥接模型）

采用 **“会话级 1:1 桥接（1 H5 在线用户 = 1 `pion.PeerConnection` ⇄ 1 `agoraservice.RtcConnection`）”** 的无房间亲和性架构，跨节点与跨端路由统一由声网 SD-RTN 在密文态下完成：

```text
┌────────────────────┐         HTTPS (登录/申请网关票据)         ┌─────────────────────────────┐
│                    │ ───────────────────────────────────────► │  业务鉴权与密钥中心 (KMS)   │
│    H5 浏览器端     │ ◄─────────────────────────────────────── │  - 签发 H5 gatewayJwt       │
│ (自研 H5 客户端SDK)│         返回 gatewayJwt + TURN 凭证      │  - 签发声网 rtcToken        │
└─────────┬──────────┘    (前端无声网密钥、无声网 rtcToken)     │  - 托管频道密钥 Key + Salt  │
          │                                                     └──────────────┬──────────────┘
          │ 1. WSS 信令直连 (JSON-RPC)                                         │ 内网 mTLS / gRPC
          │ 2. WebRTC 媒体直连 (单端口 ICE UDPMux + DTLS-SRTP + coturn 兜底)   │ (拉取 Token + Key + Salt)
          ▼                                                                    ▼
┌─────────────────────────────────────────────────────────────────────────────────────────────┐
│                     自研 Go WebRTC 接入网关集群 (Linux x86-64, Go 1.22+)                    │
│                                                                                             │
│  ┌───────────────────────────────────────────────────────────────────────────────────────┐  │
│  │ 接入调度进程 gateway-dispatcher (纯 Go 无 Cgo 依赖)                                   │  │
│  │ - WSS 接入终结、gatewayJwt 验签、Worker 进程负载均衡、30s 闪断重连路由锚定            │  │
│  └───────────────────────────────────────────┬───────────────────────────────────────────┘  │
│                                              │ 本地 Unix Domain Socket / gRPC               │
│  ┌───────────────────────────────────────────▼───────────────────────────────────────────┐  │
│  │ 媒体工作进程池 gateway-worker (每机 N 个独立 OS 进程，每进程 1 个 agoraservice 单例)  │  │
│  │ 共享 1 个 Pion ICE UDPMux 单端口 (如 UDP 20001) + Go sync.Pool 零分配帧缓冲池          │  │
│  │                                                                                       │  │
│  │  ┌─────────────────────────────────────────────────────────────────────────────────┐  │  │
│  │  │ BridgeSession #i (Goroutine 串行控制 + 独立通道隔离)                            │  │  │
│  │  │                                                                                 │  │  │
│  │  │  [Pion WebRTC v4 半区]              [Go 媒体桥接协程组]      [声网 Go SDK 半区] │  │  │
│  │  │  1× webrtc.PeerConnection ──RTP──►  H264Packet 转 Annex-B ─► PushVideoEncoded.. │  │  │
│  │  │  - 内置 NACK / TWCC 拦截器          Opus 净荷直取         ─► PushAudioEncoded.. │  │  │
│  │  │  - TrackRemote (上行收流)           PLI ◄─► SendIntraRequest 1× RtcConnection   │  │  │
│  │  │  - TrackLocalStaticSample ◄─Sample─ OnEncodedVideoFrame ◄─── (EnableEncryption) │  │  │
│  │  │    (按远端 UID 动态挂载)  ◄─Sample─ 10ms PCM → Go Opus  ◄─── BeforeMixing 回调  │  │  │
│  │  └───────────────────────────────────────────────────────────────────┬─────────────┘  │  │
│  └──────────────────────────────────────────────────────────────────────┼────────────────┘  │
└─────────────────────────────────────────────────────────────────────────┼───────────────────┘
                                                                          │
                                    3. 声网私有协议 SD-RTN / AUT          │ (全程 AES-256-GCM2 / SM4 密文，
                                       (声网云端无密钥，按需显式订阅)     │  AutoSubscribe 设为 false)
                                                                          ▼
                                                             ┌─────────────────────────┐
                                                             │   声网 SD-RTN 全球网络  │
                                                             └────────────┬────────────┘
                                                                          │
                                                                          ▼
                                                             ┌─────────────────────────┐
                                                             │   声网 Native 客户端    │
                                                             │ (iOS/Android/Win/macOS) │
                                                             └─────────────────────────┘
```

---

## 二、Go 工程依赖、构建规范与 SDK 必打补丁

### 2.1 核心 Go 模块选型清单

| 模块职责 | 选定依赖库与包路径 | 选型理由与版本要求 |
| --- | --- | --- |
| **Go 运行时** | Go `1.22+`（官方最低要求 `>= 1.21`） | 更好的 `GOMEMLIMIT` 软内存上限控制与 Cgo 栈切换性能 |
| **声网服务端 SDK** | `github.com/AgoraIO-Extensions/Agora-Golang-Server-SDK/v2/go_sdk/rtc`（包名 `agoraservice`，`v2.4.22+`） | 官方维护的 Linux C++ Server SDK（`v4.4.33.1`）Cgo 封装，无需开启 `-tags avcodec` 或 `-tags vad_uap`（避免额外引入 FFmpeg 与高版本 GLIBC 依赖） |
| **WebRTC 服务端栈** | `github.com/pion/webrtc/v4` + `github.com/pion/interceptor` + `github.com/pion/rtp` | Go 生态事实标准，原生自带 ICE UDPMux、DTLS-SRTP、NACK 重传缓存、TWCC 带宽估计与 `TrackLocalStaticSample` 自动 RTP 分片器 |
| **Opus 音频编码** | `gopkg.in/hraban/opus.v2`（底层链接系统 `libopus-dev`） | 仅用于下行 10ms PCM 拼帧转 20ms Opus，Cgo 调用极轻，单核可支撑数百路音频编码 |
| **WSS 信令服务** | `github.com/coder/websocket`（原 `nhooyr.io/websocket`） | 原生支持 `context.Context` 超时控制、并发安全写与零额外内存膨胀 |
| **进程间通信与监控** | `google.golang.org/grpc`（基于 Unix Domain Socket）+ `prometheus/client_golang` | Dispatcher 与 Worker 之间毫秒级本机控制通信与指标暴露 |

### 2.2 编译部署与运行环境硬性要求

1. **生产操作系统与架构**：Linux `x86-64`（推荐 Ubuntu 22.04 LTS，`glibc >= 2.28`）。
   - *注*：虽然 Go SDK 近期加入了 Linux `arm64` 库，但官方仓库明确标注 `arm64` 尚未经过严格压测，生产环境统一锁定 **`linux/amd64`**；macOS 动态库仅限开发者本机联调编译，严禁上线。
2. **SDK 本地构建与动态库装载**：
   - 将 `Agora-Golang-Server-SDK` 作为仓库受控子模块或 `third_party/` 目录维护，执行 `make deps && make build` 下载底层 `agora_sdk/`（含 `libagora_rtc_sdk.so`、`libagora-fdkaac.so`、`libaosl.so`），在网关 `go.mod` 中通过 `replace` 指向该本地目录。
   - 容器镜像或 systemd 启动脚本必须配置环境变量 `LD_LIBRARY_PATH` 包含 `agora_sdk` 目录（或写入 `/etc/ld.so.conf.d/agora.conf` 执行 `ldconfig`）。
3. **【关键】声网 Go SDK 上游已知缺陷修补项（必须在本地 `third_party` 中打补丁）**：
   - **缺陷位置**：`Agora-Golang-Server-SDK`（截至 `v2.4.22` / `main` 分支）的 `go_sdk/rtc/type_convert.go` 中 `CLocalUserObserver()` 函数。
   - **现象与根因**：`LocalUserObserver` 结构体（`rtc_connection.go`）与 Cgo 桥接函数（`cgo_on_intra_request_received`）均已实现，但 `CLocalUserObserver()` 分配 C 结构体时**漏写了对 `ret.on_intra_request_received` 函数指针的赋值**，导致远端 Native 客户端请求关键帧时 Go 层 `OnIntraRequestReceived` 永远不会触发。
   - **修补方案**：在 `third_party/Agora-Golang-Server-SDK/go_sdk/rtc/type_convert.go` 的 `CLocalUserObserver()` 返回前补齐该字段绑定，并在网关集成测试中专项验证回调触发。

### 2.3 Pion 单端口复用带来的网络部署简化

借助 `pion/webrtc/v4` 的 `webrtc.NewICEUDPMux` 与 `webrtc.NewICETCPMux`：
- **每个 `gateway-worker` 进程仅需占用 1 个固定 UDP 端口（及可选 1 个 TCP 端口）** 即可承载该进程内全部 H5 用户的 WebRTC 媒体流（例如单机启动 8 个 Worker 进程，仅需开放 `UDP 20001 ~ 20008` 共 8 个端口，无需在云安全组或容器网络暴露数万个随机 UDP 端口）。
- 云主机部署在弹性公网 IP（EIP 1:1 NAT）后方时，直接通过 Pion `SettingEngine.SetNAT1To1IPs([]string{publicIP}, webrtc.ICECandidateTypeHost)` 宣告公网候选地址，配合独立部署的 `coturn`（UDP/TCP 3478 + TURNS TLS 443）兜底穿透严格防火墙。

---

## 三、Go 多进程架构与 Cgo 并发安全准则

### 3.1 为什么在 Go 下仍采用“Dispatcher + 多 Worker 进程”而非单一大进程

尽管 Go 擅长单进程高并发 Goroutine，但 `agoraservice.Initialize` 底层创建的 C++ `IAgoraService` 是**进程级全局单例**，且高频音视频收发深度依赖 Cgo 跨语言调用：
1. **故障隔离**：单个 Worker 进程限制承载 **20 ~ 35 个 `BridgeSession`**（单台 16 核机器运行 6~8 个 Worker 进程）。任一底层 C++ 动态库偶发段错误不会波及整机其他进程中的通话，且进程重启仅需百毫秒级。
2. **降低 Cgo 锁竞争与 Go 调度延迟**：将 `sync.Map` 句柄查找表（`agoraservice` 内部维护的 `consByCCon` / `consByCLocalUser`）与 C++ SDK 内部网络事件循环分散到多个 OS 进程，避免百路并发下 Cgo 线程抢占拖慢 Go P（Processor）调度器。

### 3.2 Go ⇄ Cgo 边界的五条铁律（防崩溃与防内存泄漏核心规范）

在集成 `Agora-Golang-Server-SDK` 时，研发团队必须严格执行以下运行时准则：

1. **Cgo 回调切片严禁异步持有（同步深拷贝 + `sync.Pool`）**：
   - `VideoEncodedFrameObserver.OnEncodedVideoFrame` 传入的 `imageBuffer []byte` 以及 `AudioFrameObserver.OnPlaybackAudioFrameBeforeMixing` 传入的 `frame.Buffer []byte`，其底层数组指针直接指向 C++ 栈/瞬态堆内存，**函数一旦 `return` 立即失效或被覆写**。
   - **强制规范**：回调内只做一件事——从全局 `sync.Pool` 借出字节切片，同步 `copy` 数据与元数据结构体后，通过非阻塞 `select` 投递给该远端流专属的发送 Goroutine，严禁在 Cgo 回调内直接调用 Pion `WriteSample`、`libopus` 编码或抢占业务互斥锁（阻塞声网 C++ 回调线程会导致整进程收流卡死）。
2. **`AgoraServiceConfig` 全局初始化避坑参数**：
   - `EnableVideo`：Go SDK 默认值为 **`false`**，必须显式设为 **`true`**，否则无法创建任何视频收发器。
   - `EnableAudioProcessor`：设为 `true`；`EnableAudioDevice`：设为 `false`。
   - `AudioScenario`：Go SDK 默认值为 `AudioScenarioAiServer`（AI 专用场景，若远端 Native 版本不支持 AI QoS 会触发能力缺失回退）。面向常规真人与 H5 互通，应显式设为 **`AudioScenarioDefault`**（或低延迟连麦 `AudioScenarioChorus`），并同时注册 `RtcConnectionObserver.OnAIQoSCapabilityMissing` 兜底回调返回 `int(AudioScenarioDefault)`。
   - `APMModel`：设为 `ApmModeOff(0)`，关闭无谓的服务端 AI 降噪算力消耗。
   - `ShouldCallbackWhenMuted`：保持默认 `0`（当远端 Native 用户静音时，SDK 自动停止触发 `OnPlaybackAudioFrameBeforeMixing`，天然节省静音期的 Opus 编码 CPU）。
   - `IdleMode`：保持默认 **`true`**（调用 `conn.Release()` 时，Go SDK 内部会自动将该连接放入 2 秒延迟销毁队列 `idleQueue`，完美规避断开瞬间底层 C 异步回调导致的野指针崩溃）。
3. **`NewRtcConnection` 预分配发流管道规则**：
   - 声网 Go SDK v2 的 `NewRtcConnection(cfg *RtcConnectionConfig, publishConfig *RtcConnectionPublishConfig)` **仅在创建连接时**根据 `publishConfig` 初始化内部 `encodedAudioSender`/`audioTrack` 与 `encodedVideoSender`/`videoTrack`（且 `publishConfig` 不可为 `nil`）。
   - **强制规范**：无论 H5 用户入会时初始角色是主播还是观众（后续可能上麦），创建连接时统一配置：
     - `IsPublishAudio: true`、`AudioPublishType: agoraservice.AudioPublishTypeEncodedPcm`（注：Go SDK 常量命名虽带 `Pcm` 字样，源码实际绑定的是 `NewAudioEncodedFrameSender` 已编码音频发送器）
     - `IsPublishVideo: true`、`VideoPublishType: agoraservice.VideoPublishTypeEncodedImage`
     - 预创建轨道不会向频道发流，只有当客户端真正调用 `rtc.publish` 时，网关才按需调用 `conn.PublishAudio()` / `conn.PublishVideo()`。
4. **GC 与运行时参数调优**：
   - 由于每个 Worker 进程内的音视频帧缓冲全部走 `sync.Pool` 复用且 C++ 内存不在 Go 堆统计内，为防止 Go GC 因堆小而过度休眠或因瞬时切片分配抖动，启动环境变量统一设置 `GOMEMLIMIT`（如单 Worker 设为 `1536MiB`）与 `GOMAXPROCS`（按容器配额核数对齐）。
5. **优雅停机顺序**：
   - Worker 退出前须等待所有活跃 `BridgeSession` 执行完 `conn.Disconnect()` + `conn.Release()`，并额外等待 **2.5 秒**（大于 `IdleMode` 的 2 秒异步回收周期），最后再调用一次全局 `agoraservice.Release()`。

---

## 四、核心业务与媒体桥接实现细则（Go 组件级映射）

### 4.1 工程目录与包分层规划（逻辑结构说明）

| Go 内部包名 | 核心职责 |
| --- | --- |
| `cmd/gateway-dispatcher` | WSS 接入网关主程序：TLS 终结、`gatewayJwt` 校验、Worker 调度、监控指标汇聚 |
| `cmd/gateway-worker` | 媒体桥接工作进程主程序：初始化 `agoraservice` 单例、Pion `API`（含 `UDPMux` 与 Interceptors）、UDS 控制服务端 |
| `internal/kms` | 与业务鉴权/密钥中心的 mTLS 客户端：获取 `rtcToken`、`EncryptionKey`、`EncryptionKdfSalt` 及 `coturn` 临时 HMAC 凭证 |
| `internal/session` | `BridgeSession` 状态机、单一控制 Goroutine 事件循环、`negotiationSeq` 串行 SDP 协商器、30 秒断线重连缓存 |
| `internal/webrtcx` | 封装 `pion/webrtc/v4`：`MediaEngine` 编解码注册（仅开放 H.264/VP8/Opus）、NACK/TWCC 拦截器装配、动态下行 `TrackLocalStaticSample` 槽位池 |
| `internal/agorax` | 封装 `agoraservice.RtcConnection`：加密启用、密钥字节擦除、Observer 事件转 Go Channel、1 秒节流 `SendIntraRequest` 调度器 |
| `internal/codec/h264bridge` | 上行 `codecs.H264Packet` 组帧、Annex-B 起始码拼接、SPS/PPS 缓存与 IDR 帧头自动补齐、丢包断链检测与 PLI 触发 |
| `internal/codec/audiobridge`| 上行 Opus RTP 净荷直取；下行 `AudioFrame` 10ms 双帧拼接器与 `hraban/opus` 编码池 |

### 4.2 频道加密配置与内存清零（`internal/agorax`）

1. **连接参数初始化**：
   - `RtcConnectionConfig`：`AutoSubscribeAudio: false`、`AutoSubscribeVideo: false`、`ClientRole: ClientRoleBroadcaster`（或 `ClientRoleAudience`）、`ChannelProfile: ChannelProfileLiveBroadcasting`。
2. **启用内置加密（严格在 `conn.Connect` 之前执行）**：
   - 调用 `conn.EnableEncryption(1, &agoraservice.EncryptionConfig{...})`：
     - 商业标准场景：`EncryptionMode: agoraservice.EncryptionModeAes256Gcm2`（或 `Aes128Gcm2`），传入 `EncryptionKey`（与 Native 端完全一致的密钥字符串）与长度严格为 **32 字节** 的 `EncryptionKdfSalt []byte`，并设 `DatastreamEncryptionEnabled: true`。
     - 国密场景：`EncryptionMode: agoraservice.EncryptionModeSm4128Ecb`。
   - 调用返回 `0` 后，立即将 Go 切片中的 `EncryptionKdfSalt` 逐字节清零；监听 `RtcConnectionObserver.OnEncryptionError`，一旦非零立即告警并通知前端。
   - 调用 `conn.Connect(rtcToken, channelId, uidStr)` 入会（Go SDK v2 的 `Connect` 内部会在加密配置生效后自动创建加密 `dataStreamId`，可直接通过 `conn.SendStreamMessage` 与 Native 端互通加密控制消息）。

### 4.3 视频零转码直通管线（Pion ⇄ 声网 Go SDK）

#### （1）上行视频（H5 浏览器 → Pion `TrackRemote` → `conn.PushVideoEncodedData`）
1. **Pion 自动重传与收包**：Pion `Interceptor` 自动处理底层 SRTP 解密与缺失序号的 RTCP NACK 重传请求，上层循环调用 `trackRemote.ReadRTP()` 读取按序或重传后的 `*rtp.Packet`。
2. **解包与帧完整性状态机**：
   - H.264 使用 Pion `codecs.H264Packet` 解析每个 RTP 净荷（自动拆解 `STAP-A` 与重组 `FU-A`）；VP8 使用 `codecs.VP8Packet`。
   - 跟踪 RTP `SequenceNumber` 连续性与时间戳边界（`Marker == true` 或时间戳切换）：
     - 若发现序号跳变（Pion NACK 等待超时后仍缺失包），标记当前流进入 **`WaitKeyframe`** 态，**丢弃残缺帧及后续所有非关键帧**，立即调用 `pc.WriteRTCP([]rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: uint32(trackRemote.SSRC())}})` 请求浏览器重发关键帧，绝不把破损 P 帧送入声网导致 Native 端花屏。
3. **SPS/PPS 缓存与关键帧判定**：
   - 实时缓存最新收到的 `NALU Type 7 (SPS)` 与 `NALU Type 8 (PPS)`。
   - 当组装出的完整帧含 `NALU Type 5 (IDR)` 时，确保帧缓冲头部包含 `00 00 00 01 [SPS] 00 00 00 01 [PPS]`，并设置 `EncodedVideoFrameInfo`：
     - `CodecType: agoraservice.VideoCodecH264`（或 `VideoCodecVp8`）
     - `FrameType: agoraservice.VideoFrameKeyFrame`（非 IDR 帧设为 `VideoFrameDeltaFrame`）
     - `FramesPerSecond`：按最近 1 秒收帧数动态填入（如 `15` / `24` / `30`）
     - `StreamType: agoraservice.VideoStreamHigh`（若开启 Simulcast 双流，对 `trackRemote.RID() == "l"` 映射为 `VideoStreamLow`）
   - 调用 `conn.PushVideoEncodedData(annexBData, &frameInfo)` 完成零转码上行推送。

#### （2）下行视频（`OnEncodedVideoFrame` → Pion `TrackLocalStaticSample` → H5 浏览器）
1. **按需零解码订阅**：当收到客户端 `rtc.subscribe(remoteUid, "video", streamType)` 时：
   - 调用 `conn.GetLocalUser().SubscribeVideo(remoteUid, &agoraservice.VideoSubscriptionOptions{ StreamType: VideoStreamHigh, EncodedFrameOnly: true })`。
   - *Go SDK 优势*：Go SDK v2 的 `VideoEncodedFrameObserver.OnEncodedVideoFrame(uid string, imageBuffer []byte, frameInfo *EncodedVideoFrameInfo) bool` 回调已将远端 UID 直接转换为 `string`，无需业务层再做整型/字符串 UID 查表转换。
2. **Pion 自动 RTP 封包与 NACK 缓存**：
   - 每个被订阅的远端视频对应一个 Pion `*webrtc.TrackLocalStaticSample`（编码设为 `webrtc.MimeTypeH264` 或 `webrtc.MimeTypeVP8`）。
   - 下行发送 Goroutine 从该 `remoteUid` 的环形通道取出深拷贝的编码帧，计算与上一帧的采集时间差作为 `Sample.Duration`（首帧默认 `33ms`），直接调用 `videoTrackLocal.WriteSample(media.Sample{Data: buf, Duration: delta})`：
     - Pion 内部自动调用 `H264Payloader` 将 Annex-B 码流按 `1200B` MTU 切分为 Single NALU / `FU-A` RTP 包，自动递增 RTP SequenceNumber 与 90kHz Timestamp；
     - Pion 内置的 `nack.ResponderInterceptor` 自动缓存发出的 RTP 包并响应 H5 浏览器的丢包重传请求，无需手写重传环形缓冲区；
     - 发送完毕后将 `buf` 归还至 `sync.Pool`。

### 4.4 音频桥接管线（上行直通 + 下行 Go Opus 轻转）

1. **上行音频（零转码直通）**：
   - 从音频 `TrackRemote.ReadRTP()` 取出 `pkt.Payload`（纯 Opus 帧，48kHz / 20ms），直接调用：
     - `conn.PushAudioEncodedData(pkt.Payload, &agoraservice.EncodedAudioFrameInfo{ Codec: agoraservice.AudioCodecOpus, SampleRateHz: 48000, SamplesPerChannel: 960, NumberOfChannels: 1 })`。
2. **下行音频（屏蔽 Native `JC1`/`AAC` 编码差异）**：
   - 入会时调用 `conn.GetLocalUser().SetPlaybackAudioFrameBeforeMixingParameters(1, 48000)` 并通过 `conn.RegisterAudioFrameObserver` 注册回调（`enableVad = 0`）。
   - **默认独立远端音轨模式**：每个已订阅的 `remoteUid` 分配一个独立 Goroutine 与一个 `*opus.Encoder`（`48000Hz, 1ch, opus.AppVoIP`，开启 Inband FEC）。收到两次连续 10ms（`480 samples / 960 bytes`）PCM 帧拼满 20ms（`960 samples`）后，调用 `encoder.Encode(pcmInt16, opusOutBuf)`，再通过对应的音频 `*webrtc.TrackLocalStaticSample` 调用 `WriteSample(media.Sample{Data: opusPacket, Duration: 20 * time.Millisecond})` 发往浏览器。
   - **大房间可选混音单轨模式**：12 人以上会议可切换为监听 `OnPlaybackAudioFrame`（单路已混音 10ms PCM），整条 `BridgeSession` 仅维护 **唯一 1 个** `*opus.Encoder` 与 **1 条常驻下行音轨**，远端人员进出无需任何音频 SDP 重协商。

### 4.5 关键帧与带宽自适应闭环

1. **H5 → Native 关键帧请求（1 秒尾部补发节流器）**：
   - 下行视频 `RTCRtpSender` 启动独立 `ReadRTCP()` 监听协程，捕获浏览器发来的 `*rtcp.PictureLossIndication` 或 `*rtcp.FullIntraRequest`。
   - 由于 `conn.SendIntraRequest(remoteUid)` 最小生效间隔为 **1 秒**，每个 `remoteUid` 维护一个 `time.Timer` 节流状态机：距上次发送满 `1s` 则立即调用 `conn.SendIntraRequest(remoteUid)`；未满 `1s` 则挂起定时器，到满 `1s` 时刻自动补发一次。
   - 连接创建后通过 `conn.GetAgoraParameter().SetParameters("{\"rtc.video.enable_minor_stream_intra_request\":true}")` 确保小流关键帧请求生效。
2. **Native → H5 关键帧请求**：
   - 打上 2.2 节所述的 Cgo 单行补丁后，当收到 `LocalUserObserver.OnIntraRequestReceived` 回调时，立即通过 Pion `pc.WriteRTCP` 向浏览器视频流发送 `PictureLossIndication`，并同步发送一条 WSS `rtc.requestKeyframe` 通知双保险。
3. **自适应码率与大小流联动**：
   - Pion `gcc.SendSideBWE` 实时输出下行往 H5 浏览器的估计可用带宽 `targetBitrate`：当带宽低于阈值持续 2 秒时，自动调用 `SubscribeVideo` 将对应远端流切为 `VideoStreamLow` 并请求关键帧；带宽充裕持续 5 秒后切回 `VideoStreamHigh`。
   - 上行侧结合 Pion 接收端丢包/延迟评估与 `LocalUserObserver.OnLocalVideoTrackStatistics` 中的 `TargetMediaBitrateBps`，通过 WSS `rtc.bitrateAdvice` 动态调节 H5 浏览器视频编码器上限码率。

---

## 五、与自研 H5 客户端 SDK 的信令协议对齐

本 Go 网关对外暴露的 WSS JSON-RPC 协议与配套文档《自研 H5 客户端 SDK（浏览器直连网关）实现方案》完全一致，核心契约保持不变：

1. **会话生命周期指令**：`session.join`（验签 `gatewayJwt`、拉取 KMS 密钥与 Token、下发 `coturn` 临时凭证与在房成员快照）、`session.resume`（30 秒断网保活窗口内重绑 WSS + Pion `ICE Restart`，声网 `RtcConnection` 不断线）、`session.renewTicket`（联动调用 `conn.RenewToken`）、`session.leave`、`session.ping`。
2. **媒体与协商指令**：`rtc.publish`、`rtc.unpublish`、`rtc.mute`（联动本地音频/视频发布启停）、`rtc.setRole`（联动 `localUser.SetUserRole`）、`rtc.subscribe`（网关 `pc.AddTransceiverFromTrack` 挂载 `TrackLocalStaticSample`，返回网关侧 `renegotiateOffer` 与显式 `mid -> remoteUid` 绑定表）、`rtc.unsubscribe`、`rtc.setStreamType`、`rtc.answer`、`rtc.iceCandidate`。
3. **无冲突串行协商（`negotiationSeq`）**：每个 `BridgeSession` 的所有信令指令均投递至单一控制 `chan cmd` 由单个主协程串行消费，天然在无锁状态下保证客户端 `publish(Offer)` 与网关 `subscribe(renegotiateOffer)` 严格排队、零 Glare 冲突。

---

## 六、容量估算、可观测性与分阶段落地计划

### 6.1 Go 网关单机容量基准预估（16 vCPU / 32 GB RAM Linux `x86-64`）

- **进程切分**：1 个 `gateway-dispatcher` 进程 + **6 ~ 8 个 `gateway-worker` 进程**（每 Worker 分配 1 个固定 UDP 端口，承载上限 25~30 个活跃 `BridgeSession`）。
- **单机并发能力**：由于视频完全零转码（仅内存 `copy` 与 RTP 拆封包），下行音频单路 `libopus` 编码仅占约 `1%~1.5%` 单核 CPU，单台 16 核主机可稳定承载 **150 ~ 200 个并发直连 H5 互动会话**（具体上限在阶段 3 压测中校准）。

### 6.2 关键监控指标（Prometheus）

- **Go 与 Cgo 运行时指标**：进程总 RSS 内存（重点监控 C++ 堆外内存增长） vs Go `HeapInuse`、活跃 Goroutine 数、Cgo 调用速率（`runtime/metrics` `/cpu/classes/scavenge` 与 cgo 调用计数）、`sync.Pool` 命中率。
- **业务与媒体健康度**：活跃 `BridgeSession` 数、Pion ICE 连通耗时 P95、TURN 转发占比、`OnEncryptionError` 计数（>0 立即 P0 告警）、上下行丢包率、关键帧节流触发率。

### 6.3 分阶段研发路线图（Go 快速迭代路径）

| 阶段 | 核心交付物 | 验收标准 |
| --- | --- | --- |
| **阶段 1：单进程 Go 原型打通（最快闭环）** | 完成 `third_party` 声网 Go SDK 编译与 `type_convert.go` 单行补丁；在单进程内跑通 `pion/webrtc/v4` ⇄ `agoraservice.RtcConnection` 双向 H.264 + Opus 互通与 `AES_256_GCM2` 加密 | H5 浏览器与 iOS/Android Native 双向音视频清晰流畅；声网侧抓包确认无密钥传输；Native 请求关键帧可正常触发 Go `OnIntraRequestReceived` |
| **阶段 2：完整协议与弱网自愈** | 补齐按需订阅/退订、`mid` 槽位复用、高低流自适应、KMS 对接、30 秒闪断 `session.resume` + Pion `ICE Restart` | 多人混合频道反复进退房、开关麦、Wi-Fi 切 5G 连续回归无黑屏、无 Goroutine 泄漏 |
| **阶段 3：Dispatcher + 多 Worker 生产化** | 拆分 `gateway-dispatcher` 与多 `gateway-worker` 进程池、接入 `coturn` 集群、完成 Prometheus 大盘与长稳疲劳压测 | 单机满载连续压测 48~72 小时，连接清零后进程 RSS 内存平稳回落、无 Cgo 崩溃 |
