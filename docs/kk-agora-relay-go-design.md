# `kk-agora-relay-go` 详细架构与技术实现方案

> **文档状态**：技术详细设计（Ready for Implementation）  
> **演进基线**：基于 [`docs/webrtc-gateway-implementation-plan.md`](./webrtc-gateway-implementation-plan.md) 深化设计  
> **核心技术栈**：Go `1.22+` + `pion/webrtc/v4` + `Agora-Golang-Server-SDK v2.4.22+` + WebSocket 信令（参考 [`livekit/livekit`](https://github.com/livekit/livekit) 客户端接入架构）

---

## 一、项目定位与核心架构原则

### 1.1 系统定位：声网服务端中继接入服务（非 SFU）

`kk-agora-relay-go` 是一个专为 Web / H5 客户端构建的 **声网（Agora）服务端 WebRTC 中继接入服务**，核心使命是让标准浏览器在不集成声网 Web SDK、不接触任何声网频道加密密钥（`EncryptionKey` / `EncryptionKdfSalt`）的前提下，通过标准 WebSocket + 原生 `RTCPeerConnection` 与声网频道内的 iOS / Android / Windows / macOS Native 客户端及其他 H5 客户端实现高质量、端到端密文隔离的实时音视频互通。客户端只持有业务系统签发的 `gatewayJwt`；声网 `rtcToken` 不下发给客户端，由中继凭 `gatewayJwt` 经内网 mTLS 向业务系统一次换取（详见第二章接入握手与 2.4 节信令契约）。

在架构边界上，`kk-agora-relay-go` 严格遵循以下三条核心铁律：

1. **绝不实现本地 SFU 路由，严格采用“1 Participant ⇄ 1 Agora Channel 通道”模型**：
   - 系统内 **不存在** `Room` 级别的本地音视频交换矩阵（无本地跨 `Participant` 的 RTP 扇出，无跨网关节点的级联路由）。
   - **单聊（1v1）与多聊（NvN）模型完全统一**：每一个通过 WebSocket 接入网关的客户端实例抽象为一个独立的 `Participant`；每个 `Participant` 在网关内独占绑定 **1 个 Pion 传输会话（`TransportManager`）** 与 **1 个声网服务端连接（`agoraservice.RtcConnection`）**，以该用户自身的业务身份（`uid`）独立加入目标声网频道。
   - 即便同一多聊频道内的两个 H5 用户同时连在同一台 `kk-agora-relay-go` 节点上，双方的音视频流也严格遵循 `H5-A -> Participant(A) -> Agora RtcConnection(A) -> 声网 SD-RTN -> Agora RtcConnection(B) -> Participant(B) -> H5-B` 路径转发。由此换取 **100% 无房间亲和性的水平扩容能力**，并天然对齐声网云端录制、内容审核、水晶球监控及权限管理体系。
2. **客户端接入层深度借鉴 `livekit-server` 工程实践**：
   - 吸收 `livekit-server`（`pkg/service/rtcservice.go`、`pkg/rtc/participant.go`、`pkg/rtc/transportmanager.go`、`pkg/rtc/transport.go`）经过大规模生产验证的客户端接入模型：包括 **WebSocket 异步信令源/汇（`SignalSource` / `ResponseSink`）解耦**、**双 PeerConnection（`Publisher PC` + `Subscriber PC`）零冲突协商架构**、**防抖重协商状态机（Debounced Negotiation）**、**Trickle ICE 乱序缓冲** 以及 **`SyncState` 无感闪断恢复机制**；同时彻底剥离其 SFU 房间路由层。
3. **媒体处理坚持“直通优先，按需转码兜底（Pass-through First, Transcode Only When Necessary）”**：
   - **能不解码就不解码**：凡是浏览器与声网频道端编解码格式兼容的媒体流（上行 Opus 音频、上下行 H.264 / VP8 视频、高版本浏览器协商一致的 H.265 / AV1 视频），一律走 **L0 净荷直通** 或 **L1 零转码 RTP 拆封包转发**，严禁引入编解码损耗与算力浪费。
   - **不能直通才按需转码**：仅在底层协议或终端能力存在客观代差时（例如：声网 Native 默认发送 `JC1` / `NOVA` / `AAC` 私有音频需下行轻转为 WebRTC 标准 `Opus`；或远端 Native 强发 `H.265` 视频而低版本 WebView 仅支持 `H.264`/`VP8`；或特殊终端上行 `G.711` 音频），才针对该条特定轨道按需挂载 **L2 转码器**。

### 1.2 总体系统架构图

```text
┌──────────────────────┐       HTTPS (业务登录 / 申请接入票据)       ┌─────────────────────────────┐
│     H5 / Web 客户端   │ ─────────────────────────────────────────► │  业务鉴权与密钥中心 (KMS)    │
│  (WebSocket + 原生    │ ◄───────────────────────────────────────── │  - 签发 H5 gatewayJwt       │
│   RTCPeerConnection) │       返回 gatewayJwt（不含 rtcToken）       │  - 凭票据换发 rtcToken      │
└──────────┬───────────┘                                            │  - 托管频道密钥 Key + Salt  │
           │ 1. WSS 信令 (/rtc, Protobuf / JSON 双协议支持)           └──────────────┬──────────────┘
           │ 2. WebRTC 媒体 (双 PC: Publisher + Subscriber, 单端口 UDPMux + TURN)     │ 内网 mTLS / gRPC
           ▼                                                                        ▼
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│                        kk-agora-relay-go 集群 (Linux amd64, Go 1.22+)                           │
│                                                                                                 │
│  ┌───────────────────────────────────────────────────────────────────────────────────────────┐  │
│  │ 接入调度进程 kk-relay-dispatcher (纯 Go 无 Cgo)                                            │  │
│  │ - HTTP/WSS 升级预检、gatewayJwt 验签、Worker 多维负载权重调度、30s 重连 sid 路由锚定       │  │
│  └─────────────────────────────────────────────┬─────────────────────────────────────────────┘  │
│                                                │ Unix Domain Socket (信令反向代理 + 控制信道) │
│  ┌─────────────────────────────────────────────▼─────────────────────────────────────────────┐  │
│  │ 媒体工作进程池 kk-relay-worker #1..#N (每进程 1 个 agoraservice 全局单例 + 1 个 UDPMux)    │  │
│  │                                                                                           │  │
│  │  ┌─────────────────────────────────────────────────────────────────────────────────────┐  │  │
│  │  │ Participant 实例 (单聊/多聊完全一致的 1:1 独立桥接单元，无跨 Participant 耦合)       │  │  │
│  │  │                                                                                     │  │  │
│  │  │  [客户端接入层 - 参考 LiveKit]      [媒体中继与按需转码层]      [声网通道层]         │  │  │
│  │  │  • WSSignalSink / Source          • 上行 Opus: RTP Payload直推 ──► PushAudioEncoded │  │  │
│  │  │  • Publisher PC (Client Offer) ──►• 上行视频: RTP重组Annex-B  ──► PushVideoEncoded │  │  │
│  │  │    - TrackRemote (上行收包/NACK)   • 下行视频(同编码): 零解码  ◄── OnEncodedVideo   │  │  │
│  │  │    - DataChannel (可靠/不可靠)       Payloader + StaticRTP                          │  │  │
│  │  │  • Subscriber PC (Server Offer)◄──• 下行视频(异构如H265->H264):◄── OnFrame (按需YUV)│  │  │
│  │  │    - Debounce 防抖重协商状态机       按需转码池 -> StaticRTP      1× RtcConnection  │  │  │
│  │  │    - TrackLocalStaticRTP × M   ◄──• 下行音频: 10ms PCM -> Opus◄── BeforeMixing     │  │  │
│  │  └─────────────────────────────────────────────────────────────────────────┬───────────┘  │  │
│  └────────────────────────────────────────────────────────────────────────────┼──────────────┘  │
└───────────────────────────────────────────────────────────────────────────────┼─────────────────┘
                                         3. 声网 SD-RTN 专用传输协议 (AUT)       │
                                            全程内置 AES-256-GCM2 / SM4 密文     │
                                            (单聊 1 路 / 多聊 N 路各自独立入网)   ▼
                                                                  ┌───────────────────────────┐
                                                                  │    声网 SD-RTN 全球网络    │
                                                                  └──────┬─────────────┬──────┘
                                                                         │             │
                                                        ┌────────────────▼───┐     ┌───▼────────────────┐
                                                        │ 声网 Native 客户端  │     │ 其他 H5 Participant │
                                                        │ (iOS/Android/PC)   │     │ (经同/异网关节点)   │
                                                        └────────────────────┘     └────────────────────┘
```

---

## 二、客户端接入层设计（参考 `livekit-server` 裁剪与重构）

### 2.1 对标 `livekit-server` 的模块取舍矩阵

`livekit-server` 的核心优势在于将 **WebSocket 信令生命周期**、**WebRTC PeerConnection 状态机** 与 **后端媒体交换层** 解耦得极其干净。`kk-agora-relay-go` 在接入层对齐其设计范式，并针对“非 SFU、1:1 声网中继”定位做精准裁剪：

| `livekit-server` 原生模块 | 在 `kk-agora-relay-go` 中的取舍 | 具体落地方式 |
| --- | --- | --- |
| `pkg/service/rtcservice.go` (`RTCService`) | **保留并适配** | 提供 `GET /rtc`（WebSocket 升级）与 `GET /rtc/validate`（连接预检），解析 Token、SDK 版本、重连 `sid` 与订阅模式参数 |
| `pkg/routing` (`MessageSource` / `MessageSink`) | **保留核心抽象** | 定义 `SignalSource` 与 `ResponseSink` 接口，使 `Participant` 不直接读写 `*websocket.Conn`，支持断网 `SwapResponseSink` 无缝换壳 |
| `pkg/rtc/transportmanager.go` (`TransportManager`) | **完整借鉴** | 管理 **双 PeerConnection**（`SUBSCRIBER` 主通道 + `PUBLISHER` 发布通道），彻底消除多聊动态加减轨引发的 SDP Glare 冲突 |
| `pkg/rtc/transport.go` (`PCTransport`) | **完整借鉴** | 复刻防抖重协商状态机（`negotiateState`）、Trickle ICE 候选前置缓存队列、ICE Restart 与 TWCC/NACK 拦截器装配 |
| `pkg/rtc/uptrackmanager.go` | **精简保留** | 管理客户端上行发布的音视频 `TrackRemote`、静音状态与 Simulcast 分层（`RID`）识别，输出直接对接 `AgoraUplinkBridge` |
| `pkg/rtc/room.go` & `pkg/routing/redisrouter.go` | **彻底移除** | 无本地 `Room` 聚合与跨机路由表；每个 `Participant` 自包含生命周期，多聊房间成员拓扑由该 `Participant` 绑定的声网 `RtcConnection` 回调驱动 |
| `pkg/rtc/mediatrack.go` -> `DownTrack` (SFU 扇出) | **替换为声网下行桥** | 移除本地一对多 RTP 克隆器，替换为 `AgoraDownlinkBridge`，将声网连接回调的远端流封装为专属 `TrackLocalStaticRTP` 挂载至 `Subscriber PC` |

### 2.2 WebSocket 接入握手与异步信令管道

#### 1. 接入 URL 与握手流程
客户端通过标准 WebSocket 发起连接：
```text
wss://<gateway-domain>/rtc?access_token=<gatewayJwt>&auto_subscribe=1&adaptive_stream=1&protocol=proto&sdk=kk-h5&version=1.0.0
```
若为断网重连，将 `access_token` 替换为网关签发的会话凭证 `session_token`（`gatewayJwt` 已在首次入会时消耗），并附加 `&reconnect=1&reconnect_reason=network_switch&sid=PA_xxxxxxxxxxxx`。接入日志与网关日志不得记录 URL 查询串原文（`access_token` 与 `session_token`，传输方式见 7.4 待确认事项）。

接入握手严格按以下时序执行：
1. **HTTP 预检与验签**：升级 WebSocket 前，`Dispatcher` 用公钥校验 `gatewayJwt`（Ed25519 或 ES256 非对称签名，固定算法；校验 `aud`、`exp`、`channelId`、`uid`、发布/订阅权限位）。此步只验签、不消耗 `jti`，`jti` 在换取加密参数与 `rtcToken` 时由业务侧核销。验签通过后执行入口控制（见第 6 步）。若携带 `reconnect=1&sid=...`，改为校验会话凭证 `session_token`（见 2.6 节），并由 `Dispatcher` 查询本地路由锚定表，将请求精准代理至原 `Participant` 驻留的 `Worker` 进程。
2. **首帧 `join` 校验**（新建会话与闪断重连均执行）：WebSocket 建立后 10 秒内，客户端必须发送第一条信令 `join{protocolVersion, sdkVersion}`，不携带 `appId` 与 `rtcToken`。中继校验协议版本；不满足则回复 `error` 并立即关闭连接。`appId` 由 Worker 配置 `agora.app_id` 决定，不由客户端提供。`rtcToken` 与 `uid` 的匹配由声网服务端在 `Connect` / `RenewToken` 时校验（中继不持有 App Certificate）。
3. **KMS 加密密钥拉取**（仅新建会话执行）：`Worker` 通过内网 mTLS 凭 `gatewayJwt` 调用 KMS / `signal-srv` 接口 `AcquireChannelCredentials(gatewayJwt, channelId, uid, canPublish)`。KMS 验签 `gatewayJwt`、核销 `jti`（单次使用），并按 `signal-srv` 的实时通话状态核对该 `uid` 为本次通话成员；通过后一次返回 `EncryptionMode`、`EncryptionKey`、`EncryptionKdfSalt(32B)`、声网 `rtcToken` 及过期时间。KMS 不返回 TURN 凭证；`coturn` 临时 `username/credential` 由 `Worker` 使用共享密钥本地计算（HMAC-SHA1，`auth.BuildTURNCredentials`）。
4. **初始化 1:1 桥接实例**：创建 `Participant` -> 初始化 `TransportManager`（立即生成 `Subscriber PC` 初始 Offer）-> 初始化 `AgoraSession`（以 KMS 返回的 `rtcToken` 启用加密并异步调用 `Connect` 加入声网频道；`canPublish` 为假时不创建 `Publisher PC` 上行连接）。
5. **下发首帧 `JoinResponse`**：第一条下行消息立即返回 `JoinResponse`（包含 `participantSid`、`iceServers`、`subscriberPrimary: true`、初始 `Subscriber Offer SDP`、服务端协商编解码能力列表）。
6. **入口控制（评审新增）**：验签通过后、分配 `Worker` 前，`Dispatcher` 按 `uid` 与来源 IP 限制并发会话数与建连速率；同一 `uid` 在同一 `channelId` 只允许一个活跃会话。会话表由 `Dispatcher` 维护，多实例部署时的共享方式见 7.4。

#### 2. `SignalSource` / `ResponseSink` 解耦与双编码协议
参考 LiveKit `WSSignalConnection` 设计，信令帧统一采用 `SignalRequest`（上行）与 `SignalResponse`（下行）Protobuf Schema 定义（基于 `google.golang.org/protobuf`）：
- `protocol=proto`（生产默认）：使用 WebSocket `BinaryMessage` 传输紧凑 Protobuf 二进制帧，体积小、序列化开销极低。
- `protocol=json`（调试/轻量接入兼容）：使用 `protojson` 通过 WebSocket `TextMessage` 传输等价 JSON 结构，业务代码无需维护两套信令结构体。
- **有序缓冲发送队列（Sequenced Sink）**：每个下行 `SignalResponse` 递增分配单调 `seqId`，并保留最近 `128` 条未确认信令于环形队列中。客户端重连发送 `SyncState{ lastReceivedSeq }` 时，服务端立即补发断网窗口内遗漏的远端成员上下麦通知。

### 2.3 双 PeerConnection 传输架构（`TransportManager` & `PCTransport`）

在多聊场景下，客户端可能随时开关摄像头/麦克风（需要客户端发 Offer），同时声网频道内随时有其他 Native/H5 成员进出或发布新流（需要服务端 `AddTrack` 发 Offer）。若使用单一 `RTCPeerConnection`，极易发生两端同时处于 `have-local-offer` 状态的 **SDP Glare 碰撞**。

为此，`kk-agora-relay-go` 直接采用 `livekit-server` 经典的 **双 `PCTransport` 读写分离架构**：

```text
                       Participant.TransportManager
  ┌──────────────────────────────────┬──────────────────────────────────┐
  │   Subscriber PCTransport (主)     │   Publisher PCTransport (按需)    │
  │  SignalTarget = SUBSCRIBER       │  SignalTarget = PUBLISHER        │
  ├──────────────────────────────────┼──────────────────────────────────┤
  │ • 角色：服务端恒为 Offerer        │ • 角色：客户端恒为 Offerer        │
  │ • 时机：入会时立即建立连接        │ • 时机：首次发布音视频时按需建立  │
  │ • 媒体：承载全部远端下行音视频轨  │ • 媒体：接收客户端上行音视频轨    │
  │   (动态 AddTrack / RemoveTrack)  │   (OnTrack -> TrackRemote)       │
  │ • 数据：服务端下行系统控制 DataCh │ • 数据：客户端上行 reliable/lossy │
  └──────────────────────────────────┴──────────────────────────────────┘
```

#### 1. `PCTransport` 防抖重协商状态机（解决多聊进房协商风暴）
当一个 `Participant` 加入已有 15 人的声网多聊频道时，声网 SDK 会在百毫秒内连续触发数十次 `OnUserAudioTrackSubscribed` / `OnUserVideoTrackSubscribed`。`Subscriber PCTransport` 通过四态状态机将其合并为单次 SDP 协商：

- `NegotiateStateNone`：空闲态。当新增或移除 `TrackLocalStaticRTP` 时，启动 `60ms` 防抖定时器（`debounceTimer`），状态切为 `NegotiateStateDebounce`。
- `NegotiateStateDebounce`：60ms 窗口内后续所有 `AddTrack` / `RemoveTrack` 仅追加至同一 `PeerConnection` 而不重置谈判；定时器到期后调用 `pc.CreateOffer(nil)` -> `pc.SetLocalDescription(offer)`，通过 `ResponseSink` 下发 `SignalResponse_Offer`，状态切为 `NegotiateStateWaitingAnswer`。
- `NegotiateStateWaitingAnswer`：等待客户端返回 `SignalRequest_Answer` 期间，若又有新远端成员进房挂载轨道，**绝不并发调用 `CreateOffer`**，而是将状态升级标记为 `NegotiateStateRetry`。
- 收到客户端 `Answer` 并完成 `pc.SetRemoteDescription(answer)` 后：若当前标记为 `NegotiateStateRetry`，立即自动开启下一轮 `60ms` 防抖合并协商；否则回到 `NegotiateStateNone`。

#### 2. Trickle ICE 乱序候选安全缓冲
在 `PCTransport` 内维护 `pendingCandidates []webrtc.ICECandidateInit`：
- 当收到客户端 `TrickleRequest{ target, candidateInit }` 时，若对应 `PeerConnection.RemoteDescription() == nil`（常见于网络包乱序或重协商切换瞬间），先暂存入 `pendingCandidates`；
- 一旦 `SetRemoteDescription` 成功返回，立即在同一串行锁内遍历 flush 全部缓存候选至 `pc.AddICECandidate`。

#### 3. 远端轨道与声网 UID 映射规范（`StreamID` 编码约定）
借鉴 `livekit-server` 的 `packStreamID` 设计，向 `Subscriber PC` 添加下行轨道时，统一设置：
- `TrackLocalStaticRTP.StreamID()` = `agora_<remoteUid>`（例如 `agora_10086`）
- `TrackLocalStaticRTP.ID()` = `tr_<remoteUid>_<audio|video>`（例如 `tr_10086_video`）
浏览器在触发原生 `subscriberPC.ontrack = (event) => { ... }` 时，无需等待额外映射表即可直接从 `event.streams[0].id` 与 `event.track.id` 解析出该轨道归属的声网 `remoteUid`，彻底杜绝多聊并发加轨时的画面张冠李戴。

### 2.4 核心信令消息契约清单

| 方向 | 消息类型 (`SignalRequest` / `SignalResponse`) | 核心职责与声网侧联动动作 |
| --- | --- | --- |
| C → S | `join` (`JoinRequest`) | 连接建立后的**首条**信令：声明 `protocolVersion` 与 `sdkVersion`，不携带 `appId` 与 `rtcToken`；中继校验协议版本后，凭 `gatewayJwt` 经 KMS 接口换取加密参数与声网 `rtcToken`，并加入声网频道 |
| S → C | `join` (`JoinResponse`) | 下发 `participantSid`、`coturn` ICE Servers、初始 `Subscriber Offer`、编解码能力与房间配置 |
| C → S | `add_track` (`AddTrackRequest`) | 客户端声明即将发布的轨道元数据（`cid`、`type`、Simulcast 分层信息、`muted`），预注册上行槽位 |
| C ⇄ S | `offer` / `answer` (`SessionDescription`) | 携带 `target`（`PUBLISHER` 或 `SUBSCRIBER`）与 `negotiationSeq`，分路路由至对应 `PCTransport` |
| C ⇄ S | `trickle` (`TrickleMessage`) | 携带 `target`（`PUBLISHER` / `SUBSCRIBER`）的增量 ICE Candidate 双向透传 |
| C → S | `mute` (`MuteTrackRequest`) | 静音/取消静音本地轨道；联动调用声网 `localUser.MuteLocalAudioStream` 或启停 `UnpublishVideo`/`PublishVideo` |
| C → S | `subscription` (`UpdateSubscription`) | 多聊按需订阅/退订指定 `remoteUid` 的音频或视频；联动调用声网 `SubscribeVideo` / `UnsubscribeVideo` |
| C → S | `track_setting` (`UpdateTrackSettings`) | 切换指定远端视频大小流（`HIGH` / `LOW`）或暂停收流（`disabled`）；联动更新 `VideoSubscriptionOptions` |
| S → C | `update` (`ParticipantUpdate`) | 声网频道远端用户进出房（`OnUserJoined`/`OnUserLeft`）、静音/发布状态变更实时同步至客户端 |
| S → C | `speakers_changed` (`SpeakersChanged`) | 将声网 `OnAudioVolumeIndication` 转换为音量排序活跃说话人列表下发前端渲染声浪 |
| S → C | `subscribed_quality` (`SubscribedQualityUpdate`) | 根据上行网络评估通知客户端动态开关 Simulcast 层级或调整编码器 `maxBitrate` |
| C → S | `sync_state` (`SyncState`) | 闪断重连时上报客户端当前已持有的 `answer`、已发布轨道列表及 `lastReceivedSeq`，执行无损状态对齐 |
| C → S | `leave` | 客户端主动销毁 `Participant` 退出声网频道。`refresh_rtc_token` 取消：`rtcToken` 临近过期时由中继凭会话凭证向 `signal-srv` 换取新 Token 并调用 `conn.RenewToken`，客户端不参与（续期接口鉴权待确认，见 7.4） |
| C ⇄ S | `ping` / `pong` | 携带客户端时间戳与测量 RTT（`pingInterval=10s, pingTimeout=20s`），监控信令链路健康度 |

### 2.5 `Participant` 状态机与 30 秒闪断恢复机制

每个 `Participant` 严格沿以下生命周期流转：
```text
JOINING ──(WSS握手+JoinResponse)──► JOINED ──(Subscriber ICE Connected)──► ACTIVE
                                                                              │
   CLOSED ◄──(超过30s未恢复 或 收到Leave)── DISCONNECTED (30s 保活窗口) ◄──────┘
     ▲                                              │
     └────────(重连鉴权失败)──────────┬─────────────┘ (收到 reconnect=1&sid=... )
                                      ▼
                        SwapResponseSink + ICE Restart ──► 恢复 ACTIVE (声网连接全程不断线!)
```
- 当客户端遭遇电梯弱网或 Wi-Fi 切 5G 导致 WebSocket 断开或 ICE `Failed` 时，`Participant` 进入 `DISCONNECTED` 态并启动 **30 秒保活定时器**：
  - **关键优势**：在此 30 秒内，后端绑定的 `agoraservice.RtcConnection` **保持在房不断开**（仅暂停向失效 `PCTransport` 写包并通知远端短暂静默），声网频道内的其他成员不会看到该用户频繁退房又进房。
  - 客户端携原 `sid` 重连到达后，网关调用 `participant.SwapResponseSink(newSink)` 原子替换信令管道，并对 `Subscriber PC` 生成 `CreateOffer(&webrtc.OfferOptions{ICERestart: true})` 下发，客户端同步在 `Publisher PC` 发起 `ICERestart` Offer，1 秒内即可恢复双向媒体流。

### 2.6 凭证与会话生命周期（评审新增）

| 凭证 | 持有方 | 有效期 | 校验与消耗规则 |
| --- | --- | --- | --- |
| `gatewayJwt` | H5（经 WebSocket 连接请求携带） | 约 5 分钟 | `Dispatcher` 用公钥验签（不消耗）；KMS / `signal-srv` 在换取加密参数与 `rtcToken` 时核销 `jti`，单次有效 |
| 会话凭证 `session_token` | H5（断线重连时携带） | 覆盖 30 秒保活窗口，建议不超过 60 秒 | 网关签发，绑定 `sid`、`uid`、`channelId`；仅用于重连，不可用于新建会话；`Dispatcher` 验签后路由至原 `Worker` |
| 声网 `rtcToken` | 仅网关内存，不下发客户端 | 由业务系统按 `uid`、`channelId` 签发，有效期覆盖通话时长上限（具体值待业务侧确认） | 与 `uid` 绑定；`Connect` 时由声网校验；临近过期的续期方式见 7.4 |
| 加密参数（Key / Salt） | 仅 Worker 内存 | 单次通话 | `EnableEncryption` 后清零本进程副本（仅能保证我们侧副本，见 7.1） |

---

## 三、媒体中继与按需转码管线设计（直通优先原则）

### 3.1 全场景媒体处理三级决策矩阵

为彻底贯彻 **“能不解码直接转发就不解码，不能转发的才进行转码”** 的设计目标，网关在每条音视频轨道建立及首帧到达时执行如下路由判定：

| 流方向 | 输入源与编码格式 | 目标端协商格式 | 处理级别 | 核心处理路径说明 | 单路 CPU 开销 |
| --- | --- | --- | --- | --- | --- |
| **上行音频** | H5 RTP `Opus` (48kHz) | 声网 `AudioCodecOpus` | **L0 净荷直通** | `TrackRemote.ReadRTP()` 直取 `pkt.Payload`，解析 1 字节 TOC 获取采样点数，零解码直推 `PushAudioEncodedData` | `< 0.05%` 核 |
| **上行音频** | 特殊终端 RTP `PCMU` / `PCMA` | 声网 PCM / Opus | **L2 按需转码** | 纯 Go G.711 查表解码为 10ms `int16` PCM，推送至声网 PCM 通道（或经 `libopus` 编码推送） | `~ 0.3%` 核 |
| **上行视频** | H5 RTP `H.264` / `VP8` / `AV1` | 声网同名 `VideoCodec*` | **L1 零转码重封包** | Pion 收包 + NACK 补包 -> `H264Packet`/`VP8Packet` 重组完整编码帧（补齐 SPS/PPS）-> `PushVideoEncodedData` | `< 0.2%` 核 |
| **下行视频** | 声网 `H.264` / `VP8` (及协商一致的 `H.265` / `AV1`) | 浏览器 `Subscriber SDP` 已含该编码 | **L1 零转码重封包** | `SubscribeVideo(EncodedFrameOnly: true)` -> `OnEncodedVideoFrame` -> 对应 `Payloader` 切片 -> `TrackLocalStaticRTP.WriteRTP` | `< 0.2%` 核 |
| **下行视频** | 声网远端 Native 发 `H.265`（或高阶私有流） | 低版本浏览器仅支持 `H.264` / `VP8` | **L2 按需动态转码** | 自动将该 `remoteUid` 改订为 `EncodedFrameOnly: false`（优先小流 `Low`），由声网 C++ SDK 解码出 YUV420 -> 转码池编码 `H.264 CB` -> `TrackLocalStaticRTP` | `~ 8%~15%` 核 (小流 360p) |
| **下行音频** | 声网远端 Native `JC1` / `NOVA` / `AAC` / `Opus` | 浏览器标准 `Opus` (48kHz) | **L2 轻量音频转码** *(预留 L0 接口)* | 声网 SDK `OnPlaybackAudioFrameBeforeMixing` 统一解码输出 10ms PCM -> 拼满 20ms -> `hraban/opus` 编码 -> `TrackLocalStaticRTP` | `~ 1.0%` 核 (静音期 `0%`) |

> **为什么使用 `webrtc.TrackLocalStaticRTP` 替代 `TrackLocalStaticSample`？**  
> 原型方案中的 `TrackLocalStaticSample` 依赖帧到达间隔 `Duration` 累加生成 RTP 时间戳，网络抖动来包聚簇时会引发浏览器 JitterBuffer 播放变速及音画不同步。参考 `livekit-server` 实践，`kk-agora-relay-go` 下行统一采用 **`webrtc.TrackLocalStaticRTP`**：直接利用声网帧元数据中的真实采集时间戳（`CaptureTimeMs` × `90` 映射 90kHz 视频时钟，音频严格按 20ms/`960` 采样步进 48kHz 时钟）自行构造 `*rtp.Packet` 头部（含精确 `Marker` 位与 `SequenceNumber`），实现微秒级音画同步与零多余内存拷贝。

### 3.2 上行音频管线：Opus RTP 净荷零转码直通

1. **SDP 强优先级约束**：在 Pion `MediaEngine` 注册音频编解码器时，将 `audio/opus (48000Hz, 2ch, minptime=10;useinbandfec=1;usedtx=1)` 置为第一优先级，确保所有现代浏览器 100% 协商为 Opus。
2. **零解码直推流程**：
   - 独立协程循环调用 `audioTrackRemote.ReadRTP()` 获取解密后的 `*rtp.Packet`。
   - 若 `len(pkt.Payload) == 0`（RTP Padding 空包），直接忽略。
   - **Opus TOC 字节动态采样数推导**（兼容浏览器弱网自动将 `ptime` 从 20ms 调整为 40ms/60ms）：读取 `toc := pkt.Payload[0]`，无需解码即可通过 RFC 6716 查表算出单包内包含的总采样点数 `samplesPerChannel`（常规 20ms 为 `960`，40ms 为 `1920`）及声道标识。
   - 直接调用声网 Go SDK：
     ```go
     conn.PushAudioEncodedData(pkt.Payload, &agoraservice.EncodedAudioFrameInfo{
         Codec:             agoraservice.AudioCodecOpus,
         SampleRateHz:      48000,
         SamplesPerChannel: samplesPerChannel,
         NumberOfChannels:  channels, // 默认 1 (单声道语音) 或按 TOC 设定
     })
     ```
3. **G.711 兜底转码分支**：若 `audioTrackRemote.Codec().MimeType` 为 `audio/PCMU` 或 `audio/PCMA`，自动路由至内置纯 Go `g711Decoder` 还原为 8kHz -> 16kHz/48kHz PCM 后推入声网音频轨。

### 3.3 下行音频管线：多聊可扩展的轻量编码架构

由于声网移动端/桌面端 Native SDK 默认采用自研 `JC1` / `NOVA` 语音编码或 `AAC` 音乐编码，声网服务端 SDK 通过 `AudioFrameObserver` 屏蔽了远端异构编码差异，向 Go 层吐出 `10ms`（`48000Hz, 1ch = 480 samples = 960 bytes`）标准 `int16` PCM 帧。

1. **统一抽象 `AudioDownlinkRelay`（预留未来 Opus 编码帧直通能力）**：
   - 定义 `PushEncodedOpus(remoteUid string, opusPayload []byte, pts uint32)`（L0 直封 RTP 路径）与 `PushPCM10ms(remoteUid string, pcm []byte)`（L2 `libopus` 编码路径）双入口。
2. **默认独立远端音轨模式（单聊 & <= 12 人多聊）**：
   - 入会设置 `localUser.SetPlaybackAudioFrameBeforeMixingParameters(1, 48000)`，保持 `ShouldCallbackWhenMuted = 0`（远端静音时 C++ 层零回调，不消耗任何 Go/Opus 算力）。
   - 每个已订阅的 `remoteUid` 对应一个轻量级 `RemoteAudioWorker`：
     - Cgo 回调 `OnPlaybackAudioFrameBeforeMixing` 内仅从 `sync.Pool` 借出 `960B` 切片同步 `copy(buf, frame.Buffer)`，非阻塞写入该 `remoteUid` 的缓冲通道（容量 8）。
     - Worker 协程攒够连续两帧 `10ms`（共 `960 samples` / `20ms`）后，调用专属 `*opus.Encoder`（`opus.AppVoIP`, 开启 `SetInBandFEC(true)`、`SetDTX(true)`、`SetBitrate(32000)`）编码为 `~60-80B` Opus 帧。
     - 构造 `*rtp.Packet`（`SequenceNumber++`，`Timestamp += 960`，连续静音中断恢复首包置 `Marker = true`），调用该远端用户对应的 `audioTrackLocalStaticRTP.WriteRTP(pkt)` 发往浏览器。
3. **大型多聊混音单轨模式（可选配置，适用于 > 12 人大型会议）**：
   - 当会话创建参数指定 `audioMixMode = true` 时，改为监听声网 C++ 混音后的 `OnPlaybackAudioFrame` 回调。
   - 整个 `Participant` 仅创建 **1 个常驻下行 `TrackLocalStaticRTP`** 与 **1 个 `*opus.Encoder`**，无论频道内有 20 人还是 100 人，下行音频 CPU 恒定为 `1%` 单核，且远端人员进出无需触发音频轨道 SDP 重协商；同时通过 `OnAudioVolumeIndication` 经信令推送当前说话人 UID 列表驱动前端 UI 高亮。

### 3.4 上行视频管线：零转码帧重组与残帧熔断保护

1. **Pion 传输层重传保障**：`Publisher PC` 挂载 `nack.GeneratorInterceptor`，浏览器到网关之间的偶发 UDP 丢包由 Pion 底层自动通过 RTCP NACK 找回，上层 `videoTrackRemote.ReadRTP()` 收到的是修复后的包流。
2. **`RTPFrameAssembler` 零转码组帧状态机**：
   - **严禁花屏铁律**：维护 `lastSeq uint16` 与状态位 `waitingKeyframe bool`（初始为 `true`）。若检测到 `pkt.SequenceNumber != lastSeq + 1`（说明 NACK 超时后仍彻底丢包）：
     - 立即清空当前半帧缓冲区，将 `waitingKeyframe` 置为 `true`；
     - 立即调用 `publisherPC.WriteRTCP([]rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: uint32(track.SSRC())}})` 请求浏览器重发 IDR 帧；
     - 在收到下一个完整关键帧前，丢弃所有非关键帧，绝不将残缺 P 帧推入声网频道。
   - **H.264 零解码 Annex-B 拼装**：
     - 使用 Pion `codecs.H264Packet.Unmarshal(pkt.Payload)` 将 `Single NALU`、`STAP-A`、`FU-A` 统一还原为带 `0x00 0x00 0x00 0x01` 起始码的 Annex-B 字节流（直接写入从 `sync.Pool` 借出的帧 Buffer）。
     - 实时提取并缓存最新的 `SPS (NALU Type 7)` 与 `PPS (NALU Type 8)`。
     - 当 `pkt.Marker == true`（帧结束）且组出的完整帧包含 `IDR (NALU Type 5)` 时：若帧内未自带 SPS/PPS，自动在帧首部前置拼入缓存的 `00 00 00 01 [SPS] 00 00 00 01 [PPS]`，解除 `waitingKeyframe = false`，标记 `FrameType = VideoFrameKeyFrame`。
   - **VP8 零解码帧拼装**：
     - 使用 `codecs.VP8Packet.Unmarshal(pkt.Payload)` 剥离 VP8 RTP 描述头，通过 `vp8Pkt.S == 1 && vp8Pkt.PID == 0` 识别帧首包，检查 `vp8Pkt.Payload[0]&0x01 == 0` 判定关键帧。
   - **直推声网**：调用 `conn.PushVideoEncodedData(frameBuf, &EncodedVideoFrameInfo{...})` 完成零转码入网，随后归还 `frameBuf` 至 `sync.Pool`。
3. **Simulcast 上行双流支持**：
   - 若浏览器通过 `Publisher PC` 开启 Simulcast（发送 `RID="h"` 大流与 `RID="l"` 小流两个 `TrackRemote`），`UpTrackManager` 按 `trackRemote.RID()` 分别绑定两个独立的 `RTPFrameAssembler`，分别标记 `StreamType: VideoStreamHigh` 与 `StreamType: VideoStreamLow` 推送至声网。

### 3.5 下行视频管线：同编码 RTP 直封与异构编码按需转码

这是多端互通中最核心的自适应模块。每个被订阅的远端视频流由一个 `RemoteVideoRelay` 状态机托管：

```text
声网远端视频流 (remoteUid)
   │
   ├── 1. 默认发起零解码订阅: SubscribeVideo(remoteUid, { StreamType: High/Low, EncodedFrameOnly: true })
   │
   ▼
OnEncodedVideoFrame(uid, imageBuf, frameInfo) 到达首帧 / 编码变更
   │
   ├──► 检查 frameInfo.CodecType 是否存在于当前 Participant.NegotiatedSubscriberVideoCodecs 中？
   │
   ├─【命中：H.264 / VP8 / 新版浏览器已协商 H.265】──► [L1 零转码直发快速通道] (占 >95% 流量)
   │      1. Cgo 回调内 sync.Pool 深拷贝 imageBuf 投递至该流发送协程
   │      2. 调用对应 rtp.Payloader (H264Payloader / VP8Payloader / H265Payloader, MTU=1200B) 切分净荷
   │      3. 计算 RTP Timestamp = baseTs + uint32(frameInfo.CaptureTimeMs * 90)
   │      4. 逐包填充 rtp.Header (尾包 Marker=true, Seq++) 调用 TrackLocalStaticRTP.WriteRTP(pkt)
   │      5. Pion nack.ResponderInterceptor 自动缓存 RTP 包处理浏览器丢包重传
   │
   └─【未命中：典型如远端 Native 强发 H.265，而当前旧版 WebView 仅支持 H.264 / VP8】
          │
          ▼
       [L2 按需动态转码回退通道] (自动热切换，客户端无感知)
          1. 向 Worker 进程级 TranscodeLimiter 申请转码配额
          2. 调用 UnsubscribeVideo(uid) -> 重新调用 SubscribeVideo(uid, {
                 StreamType: VideoStreamLow,  // 优先切小流(如 360p/15fps)，将转码算力消耗降低 80%!
                 EncodedFrameOnly: false      // 关键技巧：直接复用声网 C++ SDK 内置解码器解出 H.265!
             })
          3. 声网 SDK 回调 VideoFrameObserver.OnFrame(channelId, uid, yuvI420Frame)
          4. Cgo 回调深拷贝 YUV420 帧投递至受控 VideoTranscodePool (OpenH264 / 硬件加速插件)
          5. 编码输出 H.264 Constrained Baseline (42e01f, Ultrafast, Zero-Latency) Annex-B 码流
          6. 汇入上述第 2~4 步相同的 H264Payloader -> TrackLocalStaticRTP 发送管线！
```

**工程亮点说明**：
- 声网 `LocalUser.SubscribeVideo` 的 `EncodedFrameOnly` 参数是 **远端 UID 粒度** 的！这意味着在一个 8 人多聊频道中，如果 7 个端发的是 H.264、只有 1 个旧版 Android 端强发了 H.265，网关能够让 **前 7 路保持 100% 零解码直通**，**仅对那 1 路 H.265 启用声网内置解码 + 轻量 H.264 重编**，实现性能与兼容性的极致平衡。
- **转码熔断保护**：每个 `kk-relay-worker` 进程设置最大并发视频转码路数上限（如单 Worker `maxVideoTranscoders = 4`）。若超出配额，向客户端下发 `StreamStateUpdate{ state: CODEC_UNSUPPORTED_FALLBACK_AUDIO }` 提示降级为纯音频收听，严防转码打满整机 CPU 拖垮同进程其他直通会话。

### 3.6 关键帧联动（PLI/FIR）与弱网带宽自适应（BWE）

1. **下行关键帧请求（H5 → 网关 → 声网远端）**：
   - 每个挂载至 `Subscriber PC` 的视频 `*webrtc.RTPSender` 启动独立 `ReadRTCP()` 协程。
   - 当捕获到浏览器发来的 `*rtcp.PictureLossIndication` 或 `*rtcp.FullIntraRequest`（或者新订阅首包挂载完成）时，交由该 `remoteUid` 专属的 **1 秒尾部补发节流器（Trailing-Edge Throttler）** 处理：
     - 距上次对该 `remoteUid` 调用 `conn.SendIntraRequest(remoteUid)` 已满 `1s`：立即调用；
     - 未满 `1s`：合并请求并挂起定时器，在距上次调用满 `1s` 时刻自动补发一次（规避声网 SDK 1 秒内重复调用静默丢弃限制）。
   - 连接初始化时固定注入私有参数：`conn.GetAgoraParameter().SetParameters("{\"rtc.video.enable_minor_stream_intra_request\":true}")`，确保小流关键帧请求同样生效。
2. **上行关键帧请求（声网远端 → 网关 → H5）**：
   - 当声网回调 `LocalUserObserver.OnIntraRequestReceived` 触发时（须打上第五章所述 SDK 补丁），立即向 `Publisher PC` 写入 RTCP `PictureLossIndication` 直达浏览器编码器。
3. **双向带宽自适应（TWCC 联动声网高低流）**：
   - **下行侧（借鉴 LiveKit `StreamAllocator` 轻量化策略）**：Pion `Subscriber PC` 启用 TWCC 发送端带宽估计器（`SendSideBWE`）。当估计下行可用带宽低于当前已订阅流总码率持续 `2s` 时，按优先级先将非主讲宫格视频切换为 `VideoStreamLow`，极端弱网下暂停远端次要视频（仅保音频不断）；带宽恢复充裕持续 `5s` 后平滑切回。
   - **上行侧**：结合 Pion 接收端 RTCP Receiver Report 丢包率与声网 `OnLocalVideoTrackStatistics` 中的 `TargetMediaBitrateBps`，通过 WebSocket 下发 `SubscribedQualityUpdate` 动态限制浏览器 `RTCRtpSender.setParameters` 的编码码率上限。

### 3.7 数据通道桥接（DataChannel ⇄ Agora DataStream）

- 客户端在 `Publisher PC` 创建的 DataChannel（`_reliable` / `_lossy`）收到二进制/文本业务控制包后，调用 `conn.SendStreamMessage(dataStreamId, payload)`（受声网频道内置加密保护）广播至频道内 Native 客户端。
- 声网侧回调 `LocalUserObserver.OnStreamMessage(userId, streamId, data)` 后，封装发送者 `userId` 元数据头，通过 `Subscriber PC` 下行 DataChannel 实时转发给浏览器。

---

## 四、单聊与多聊统一中继模型专项设计

### 4.1 为什么“单聊/多聊均每 Participant 一条独立声网通道”是最优解

```text
【多聊同频道示例：H5-用户A、H5-用户B 与 Native-用户C 同在 Channel "room_888"】

  H5-用户A ◄═WebRTC═► [Worker-1: Participant(uid=A) ◄═► RtcConnection(room_888, uid=A)] ◄═SD-RTN═╗
                                                                                                 ╠═► 声网频道 "room_888"
  H5-用户B ◄═WebRTC═► [Worker-2: Participant(uid=B) ◄═► RtcConnection(room_888, uid=B)] ◄═SD-RTN═╣
                                                                                                 ║
  iOS-用户C (声网 Native SDK 直连) ◄══════════════════════════════════════════════════════SD-RTN═╝
```

1. **零自环回声（Echo-Free by Design）**：因为 `Participant(uid=A)` 使用 `A` 自己的 `uid` 建立 `RtcConnection`，声网 SD-RTN 云端天然不会把 `A` 发布的音视频回推给 `RtcConnection(uid=A)`，而会精准路由给 `RtcConnection(uid=B)` 与 `iOS-用户C`，无需网关手写复杂的音源混音剔除（Mix-Minus）逻辑。
2. **完全无状态水平扩展**：负载均衡器无需感知 `room_888` 在哪台机器上，`H5-用户A` 与 `H5-用户B` 落在全球任意两台网关节点均可低延迟互通，任意节点缩容摘流互不牵连。
3. **单聊零额外税**：在 1v1 单聊中，该模型退化为最精简的 `1 PeerConnection ⇄ 1 RtcConnection` 点对点桥接，内存与协程开销降到最低。

### 4.2 多聊场景三大工程优化措施

1. **显式按需订阅治理（`SubscriptionManager`）**：
   - `RtcConnectionConfig` 底层强制设定 **`AutoSubscribeAudio: false, AutoSubscribeVideo: false`**。
   - **单聊与 <= 6 人小群聊（`auto_subscribe=1`）**：`SubscriptionManager` 在收到 `OnUserAudioTrackStateChanged` / `OnUserVideoTrackStateChanged` 时自动发起订阅（超过 4 路视频时自动将缩略图订阅为 `VideoStreamLow`）。
   - **大型多聊（`auto_subscribe=0` 或翻页宫格模式）**：前端仅对当前屏幕可见页的 `remoteUid` 发送 `UpdateSubscription{ subscribe: true }` 与 `UpdateTrackSettings{ quality: HIGH | LOW }`；翻出屏幕的成员立即触发 `UnsubscribeVideo` 释放网关收流带宽与封包开销。
2. **SDP 媒体行槽位复用（Transceiver Slot Recycling，借鉴 LiveKit）**：
   - 在多聊频道中人员频繁进出时，若每次远端退房仅简单调用 `RemoveTrack` 而不复用 `RTPTransceiver`，浏览器 SDP 中的 `m=video` / `m=audio` 废弃槽位（`a=inactive`）会不断累加至上百行，拖慢每次重协商至数百毫秒。
   - `Subscriber PCTransport` 维护空闲池 `recycledTransceivers`：远端退房时将对应 Transceiver 置为 `inactive` 回收，新远端成员进房且编码类型一致时优先调用 `ReplaceTrack` 复用已有槽位，使 SDP 体积恒定受控。
3. **多维负载感知的 Worker 调度权重**：
   - 单聊 `Participant`（1 上 1 下）与 16 人多聊 `Participant`（1 上 15 下）消耗的 Cgo 回调频率与内存差异显著。
   - 每个 `Worker` 每秒向本机 `Dispatcher` 上报实时负载分：
     \[
     \text{WorkerLoadScore} = 1.0 \times N_{\text{participants}} + 0.25 \times N_{\text{downlinkTracks}} + 4.0 \times N_{\text{activeVideoTranscoders}}
     \]
   - `Dispatcher` 始终将新接入的 WebSocket 会话分配给 `WorkerLoadScore` 最低且未超硬上限的 `Worker` 进程。

---

## 五、多进程运行时、Cgo 安全铁律与声网 SDK 补丁

### 5.1 `Dispatcher + 多 Worker` 多进程架构与网络规划

由于声网 `agoraservice.Initialize` 底层创建的 C++ `IAgoraService` 是 **OS 进程级全局单例**，且高并发 Cgo 调用存在线程绑定与潜在 C++ 异常风险，单机部署固定采用 **1 个纯 Go `kk-relay-dispatcher` 进程 + \(K\) 个 `kk-relay-worker` 进程**（16 核机器推荐 \(K = 6 \sim 8\)）：

- **端口极简规划**：每个 `kk-relay-worker` 进程通过 `pion/webrtc/v4` 的 `webrtc.NewICEUDPMux` 与 `webrtc.NewICETCPMux` **仅绑定 1 个固定 UDP 端口 + 1 个可选 TCP 端口**（例如 Worker `#1..#8` 对应 `UDP/TCP 20001 ~ 20008`），即可承载该进程内全部 25~35 个 `Participant` 的 `Publisher PC` 与 `Subscriber PC` 流量！
- **NAT 1:1 与 TURN 穿透**：云主机 EIP 环境通过 `SettingEngine.SetNAT1To1IPs([]string{publicIP}, webrtc.ICECandidateTypeHost)` 宣告公网直连地址；严苛企业防火墙环境自动回退至 `JoinResponse` 下发的 `coturn`（UDP/TCP 3478 + TURNS 443）中继。
- **进程间信令透明反向代理**：`Dispatcher` 完成 `gatewayJwt` 或 `session_token` 验签、入口控制与重连 `sid` 路由查询后，通过本机 **Unix Domain Socket (`unix:///run/kk-relay/worker-<id>.sock`)** 将 WebSocket 连接零开销反向代理至目标 `Worker` 进程的 `RTCService` 处理，无需在进程间二次序列化媒体或复杂状态。

### 5.2 Go ⇄ Cgo 边界六大安全铁律

1. **Cgo 回调内存严禁跨生命周期引用**：
   - `OnEncodedVideoFrame` 的 `imageBuffer []byte`、`OnFrame` 的 `VideoFrame.YBuffer/UBuffer/VBuffer`、`OnPlaybackAudioFrameBeforeMixing` 的 `AudioFrame.Buffer` 底层均指向 C++ 瞬态内存，**回调 `return` 即刻失效**。
   - **铁律**：所有 Cgo 回调内严禁加重锁、严禁调用 Pion 发送网络包、严禁执行 Opus/H.264 编码；唯一允许的操作是从 `sync.Pool` 取出字节切片执行 `copy()` 后通过 `select { case ch <- item: default: dropMetric.Inc() }` 非阻塞投递并立即返回。
2. **`AgoraServiceConfig` 全局初始化必填项**：
   - `EnableVideo = true`（SDK 默认 `false`，漏设将导致视频收发静默失败）；
   - `EnableAudioProcessor = true`，`EnableAudioDevice = false`；
   - `AudioScenario = agoraservice.AudioScenarioDefault`（覆盖 SDK 默认的 `AudioScenarioAiServer`，并注册 `OnAIQoSCapabilityMissing` 返回 `int(agoraservice.AudioScenarioDefault)` 兼容全量旧版 Native 端）；
   - `APMModel = agoraservice.ApmModeOff`（关闭服务端无谓 AI 降噪开销）；
   - `IdleMode = true`（保留默认 2 秒连接延迟回收队列，彻底规避 `Release()` 瞬间 C++ 异步事件重入引发的野指针崩溃）。
3. **发流管道预分配规则**：
   - `agoraservice.NewRtcConnection(connCfg, pubCfg)` 仅在创建连接时初始化底层 `AudioEncodedFrameSender` 与 `VideoEncodedImageSender`。无论用户初始是否开麦开画，`pubCfg` 必须固定传入：
     - `IsPublishAudio: true, AudioPublishType: agoraservice.AudioPublishTypeEncodedPcm`（注：该枚举底层实际创建的是 `NewAudioEncodedFrameSender`，支持推送 Opus 编码帧）
     - `IsPublishVideo: true, VideoPublishType: agoraservice.VideoPublishTypeEncodedImage`
   - 连接建立后默认不调用 `PublishAudio()` / `PublishVideo()`，待客户端真正上行推流时再按需开启发布。
4. **频道加密生命周期与内存擦除**：
   - 严格在 `conn.Connect(...)` **之前** 调用 `conn.EnableEncryption(1, encCfg)`（支持 `EncryptionModeAes256Gcm2`、`Aes128Gcm2`、`Sm4128Ecb`，且开启 `DatastreamEncryptionEnabled: true`）。
   - 调用返回成功后，立即使用循环清零（`clear(kdfSalt)`）擦除 Go 堆上的 `EncryptionKdfSalt` 与 `EncryptionKey` 临时副本；监听 `OnEncryptionError` 实时告警熔断。
5. **优雅停机时序**：
   - `Worker` 收到 `SIGTERM` -> 标记 `Draining` 停止接新流 -> 并发关闭现存 `Participant`（先关 Pion `PCTransport`，再调声网 `conn.Disconnect()` + `conn.Release()`）-> **强制等待 `2.5s`**（跨过 `IdleMode` 2s 异步析构期）-> 最后调用 `agoraservice.Release()` 退出进程。
6. **Go 运行时 GC 防抖配置**：
   - C++ 动态库内存不计入 Go Heap，每个 `Worker` 进程必须显式注入环境变量 `GOMEMLIMIT=1536MiB` 与匹配的 `GOMAXPROCS`。

### 5.3 【必打补丁】声网 Go SDK `OnIntraRequestReceived` 回调修复

截至 `Agora-Golang-Server-SDK v2.4.22`，`go_sdk/rtc/type_convert.go` 的 `CLocalUserObserver()` 漏绑了关键帧请求 C 函数指针，会导致远端 Native 客户端请求关键帧时网关收不到通知。必须在仓库 `third_party/Agora-Golang-Server-SDK/go_sdk/rtc/type_convert.go` 中打入以下单行补丁：

```go
// 文件位置：third_party/Agora-Golang-Server-SDK/go_sdk/rtc/type_convert.go
func CLocalUserObserver() *C.struct__local_user_observer {
    ret := (*C.struct__local_user_observer)(C.malloc(C.sizeof_struct__local_user_observer))
    C.memset(unsafe.Pointer(ret), 0, C.sizeof_struct__local_user_observer)
    // ... 原有字段绑定保持不变 ...
    ret.on_local_video_track_statistics = C.on_local_video_track_statistics(C.cgo_on_local_video_track_statistics)
    // [PATCH REQUIRED] 补齐远端关键帧请求回调指针绑定：
    ret.on_intra_request_received = C.on_intra_request_received(C.cgo_on_intra_request_received)
    return ret
}
```

---

## 六、`kk-agora-relay-go` 工程目录结构与核心代码骨架

### 6.1 仓库目录规划

```text
kk-agora-relay-go/
├── cmd/
│   ├── kk-relay-dispatcher/          # 接入调度与 WSS 反向代理主程序 (纯 Go 无 Cgo)
│   │   └── main.go
│   └── kk-relay-worker/              # 媒体中继工作进程主程序 (Pion + Agora Cgo 单例)
│       └── main.go
├── api/
│   └── proto/                        # 客户端信令 Protobuf (SignalRequest/Response) 与内部 UDS gRPC 定义
│       ├── kk_rtc_signal.proto
│       └── worker_control.proto
├── pkg/
│   ├── protocol/                     # 生成的 pb.go、protojson 编解码器与 StreamID 打包工具
│   └── pool/                         # 分级字节缓冲池 (MTU 1500B 池 / PCM 960B 池 / 视频帧 64KB~512KB 池)
├── internal/
│   ├── dispatcher/                   # Worker 注册中心、多维负载评分调度器、sid 重连锚定表、UDS 代理
│   ├── kms/                          # 业务 KMS / signal-srv mTLS 客户端 (凭 gatewayJwt 拉取 Key / Salt 并换取 rtcToken)
│   ├── service/                      # 参考 livekit pkg/service:
│   │   ├── rtcservice.go             #   /rtc WebSocket 升级、参数预检、Participant 生命周期托管
│   │   └── ws_signal_conn.go         #   SignalSource / Sequenced ResponseSink 实现与 Ping/Pong
│   ├── rtc/                          # 参考 livekit pkg/rtc (剥离 Room/SFU):
│   │   ├── participant.go            #   Participant 状态机、SwapResponseSink、SyncState 闪断恢复
│   │   ├── transport_manager.go      #   Publisher PC + Subscriber PC 双通道协同管理器
│   │   ├── pc_transport.go           #   防抖重协商状态机、Trickle ICE 队列、Transceiver 槽位复用池
│   │   ├── uptrack_manager.go        #   客户端上行 TrackRemote 与 Simulcast RID 管理
│   │   └── subscription_manager.go   #   单聊自动订阅 / 多聊按需订阅与高低流策略控制
│   ├── agora/                        # 声网 Go SDK 安全封装层:
│   │   ├── engine_singleton.go       #   进程级 agoraservice.Initialize / Release 与全局配置
│   │   ├── session.go                #   1:1 RtcConnection 封装、加密启用与擦除、1s 关键帧节流器
│   │   └── observers.go              #   Cgo 回调零阻塞 sync.Pool 拷贝与事件分发器
│   └── bridge/                       # 双向媒体桥接与按需转码核心:
│       ├── media_bridge.go           #   串联 Participant(TransportManager) ⇄ AgoraSession 总控器
│       ├── audio_uplink.go           #   L0 Opus RTP 净荷直推 + L2 G.711 兜底解码
│       ├── audio_downlink.go         #   10ms->20ms PCM 拼帧 + hraban/opus 编码池 + 大房间混音单轨模式
│       ├── video_uplink.go           #   H.264/VP8 RTPFrameAssembler 组帧、SPS/PPS 补齐、丢包 PLI 熔断
│       ├── video_downlink.go         #   同编码 L1 Payloader+StaticRTP 直发 & 异构编码自动切 L2 转码
│       └── video_transcoder.go       #   受限并发视频转码池 (YUV420 -> OpenH264 Constrained Baseline)
├── third_party/
│   └── Agora-Golang-Server-SDK/      # 锁定版本 v2.4.22+ 并应用 type_convert.go 补丁
├── configs/
│   ├── dispatcher.yaml
│   └── worker.yaml
├── scripts/
│   └── build_linux_amd64.sh          # CGO LDFLAGS / RPATH 构建脚本
└── docs/
    ├── webrtc-gateway-implementation-plan.md
    └── kk-agora-relay-go-design.md   # 本文档
```

### 6.2 核心组件 Go 接口与结构体骨架

#### 1. `Participant` 与双 `PCTransport` 核心结构（`internal/rtc/`）
```go
package rtc

type ParticipantState int32

const (
    StateJoining ParticipantState = iota
    StateJoined
    StateActive
    StateDisconnected // 30s 保活窗口，AgoraSession 不断线
    StateClosed
)

// Participant 严格对应 1 个客户端连接与 1 条专属声网频道通道（单聊/多聊完全一致）
type Participant struct {
    sid         string
    channelID   string
    uid         string
    state       atomic.Int32 // ParticipantState

    // 信令管道（参考 LiveKit ResponseSink，支持重连原子替换）
    sinkMu      sync.RWMutex
    signalSink  ResponseSink

    // 双 PeerConnection 传输管理（Publisher + Subscriber）
    transports  *TransportManager
    upTracks    *UpTrackManager
    subManager  *SubscriptionManager

    // 1:1 专属声网通道与媒体中继桥
    agoraSess   *agora.Session
    mediaBridge *bridge.MediaBridge

    cmdCh       chan func() // 串行化控制闭包队列，无锁处理状态跃迁
    graceTimer  *time.Timer
    closeOnce   sync.Once
    closedCh    chan struct{}
}

// TransportManager 借鉴 livekit-server pkg/rtc/transportmanager.go
type TransportManager struct {
    publisher  *PCTransport // SignalTarget_PUBLISHER  (Client Always Offer)
    subscriber *PCTransport // SignalTarget_SUBSCRIBER (Server Always Offer, Primary)
}

// PCTransport 封装单个 pion/webrtc.PeerConnection 及防抖协商状态机
type PCTransport struct {
    pc                 *webrtc.PeerConnection
    target             protocol.SignalTarget
    mu                 sync.Mutex
    negotiateState     NegotiateState // None / Debounce / WaitingAnswer / Retry
    debounceTimer      *time.Timer
    pendingCandidates  []webrtc.ICECandidateInit
    freeTransceivers   map[webrtc.RTPCodecType][]*webrtc.RTPTransceiver // 多聊槽位复用池
    onOffer            func(sdp webrtc.SessionDescription)
}
```

#### 2. 视频下行“直通优先 + 按需转码回退”核心逻辑（`internal/bridge/video_downlink.go`）
```go
package bridge

type RelayMode uint8

const (
    RelayModeZeroTranscode RelayMode = iota // L1: OnEncodedVideoFrame -> Payloader -> TrackLocalStaticRTP
    RelayModeTranscodeH264                  // L2: OnFrame(YUV420) -> H264Encoder -> Payloader -> TrackLocalStaticRTP
)

type RemoteVideoRelay struct {
    remoteUID        string
    mode             atomic.Uint32 // RelayMode
    negotiatedCodecs map[agoraservice.VideoCodecType]webrtc.RTPCodecCapability

    rtpTrack         *webrtc.TrackLocalStaticRTP
    payloader        rtp.Payloader
    seqNum           uint16
    baseTimestamp    uint32

    encodedFrameCh   chan EncodedFrameItem // 来自 Cgo OnEncodedVideoFrame 深拷贝帧
    rawYUVFrameCh    chan RawYUVFrameItem  // 仅 L2 回退模式启用，来自 Cgo OnFrame 深拷贝帧
    transcoder       VideoEncoder          // 按需从进程级限流池借用
}

// HandleIncomingEncodedFrame 首帧到达或远端切换编码时动态决策直通还是转码
func (r *RemoteVideoRelay) HandleIncomingEncodedFrame(item EncodedFrameItem) {
    if _, supported := r.negotiatedCodecs[item.CodecType]; supported {
        // 【快速路径：零解码 RTP 分片直发】
        packets := r.payloader.Payload(1200, item.Data)
        rtpTs := r.baseTimestamp + uint32(item.CaptureTimeMs*90)
        for i, payload := range packets {
            r.seqNum++
            pkt := &rtp.Packet{
                Header: rtp.Header{
                    Version:        2,
                    Marker:         i == len(packets)-1,
                    SequenceNumber: r.seqNum,
                    Timestamp:      rtpTs,
                },
                Payload: payload,
            }
            _ = r.rtpTrack.WriteRTP(pkt)
        }
        pool.PutVideoBuffer(item.Data)
        return
    }

    // 【回退路径：远端发了浏览器不支持的编码（如 H.265 -> 旧版 WebView）】
    pool.PutVideoBuffer(item.Data)
    r.switchToOnDemandTranscode()
}
```

---

## 七、安全合规、可观测性与分阶段交付路线图

### 7.1 安全与密钥隔离边界

1. **客户端不持有声网加密密钥**：H5 浏览器持有网关票据 `gatewayJwt`（有效期 5 分钟，绑定单次入会上下文）、重连用的会话凭证 `session_token`，以及 `coturn` 临时动态口令（HMAC-SHA1 限时凭证）。业务系统签发的声网 `rtcToken` 只存在于网关内存中，不下发客户端。`EncryptionKey`、`EncryptionKdfSalt` 只由中继从 KMS 获取，任何情况下不下发到客户端。`rtcToken` 与 `appId` 不下发客户端，也不出现在任何客户端可见的请求或响应中；`gatewayJwt` 与 `session_token` 当前经 URL 查询串携带，接入日志与网关日志须剥离查询串（传输方式见 7.4）；中继不记录其原文日志。
   - 风险说明：`rtcToken` 是持有者即可进入该声网频道的 bearer 凭证。由于媒体已经过 `EnableEncryption` 加密且客户端拿不到加密密钥，即使网关内存中的 Token 泄露，攻击者也无法解密频道媒体，但仍可占用 uid 入会。因此 Token 有效期应尽量短，由业务系统按 `uid`、`channelId` 签发，并仅在网关内存中使用。
2. **声网云端零明文**：所有网关发往声网 SD-RTN 的媒体帧与 `DataStream` 均经 `EnableEncryption` 在本机内存内完成 `AES-256-GCM2` / `SM4-128-ECB` 加密，声网服务器仅做密文包路由。
3. **KMS 强管控**：`Worker` 与 KMS 之间强制启用双向 mTLS，所有密钥严禁写入日志、CoreDump 或磁盘文件。
   - 调用 KMS 必须携带 `gatewayJwt`。KMS 验签、核销 `jti`、核对通话成员身份，并按网关节点限流与告警；mTLS 只证明调用方身份，不足以授权。
   - 生产环境缺 KMS 地址或证书时拒绝启动；静态开发密钥只编入开发构建，不得在生产配置中回退使用。

### 7.2 核心可观测性指标（Prometheus）

| 指标分类 | 核心监控项名称（前缀 `kk_relay_`） | 告警与运维意义 |
| --- | --- | --- |
| **会话与多聊规模** | `active_participants`、`active_agora_connections`、`reconnecting_participants` | 监控实时在线会话及 30s 闪断恢复成功率 |
| **直通率 vs 转码率** | `media_tracks_total{dir, kind, mode="l0_direct\|l1_repacket\|l2_transcode"}` | 核心架构健康指标：验证 >95% 视频与上行音频处于零转码直通态，监控异构 H.265 触发 L2 转码占比 |
| **媒体传输质量** | `pion_ice_connect_duration_ms`、`turn_relay_ratio`、`uplink_frame_drop_wait_keyframe_total`、`pli_throttled_total` | 评估 ICE 连通耗时、TURN 兜底比例与上行弱网丢包断链频次 |
| **安全与异常** | `agora_encryption_errors_total`、`transcode_quota_rejected_total` | `encryption_errors > 0` 立即触发 P0 级密钥不一致告警 |
| **Go / Cgo 资源** | `process_resident_memory_bytes` vs `go_memstats_heap_inuse_bytes`、`buffer_pool_hit_ratio` | 持续比对进程总 RSS 与 Go 堆内存差值，严密监控 C++ SDK 堆外内存泄漏 |

### 7.3 四阶段研发实施计划

| 里程碑 | 阶段目标与核心交付物 | 关键验收标准 |
| --- | --- | --- |
| **M1：单进程核心闭环（双 PC + 零转码直通）** | 完成 `third_party` 声网 Go SDK 编译与 `type_convert.go` 补丁；实现借鉴 LiveKit 的 `/rtc` WebSocket 信令、双 `PCTransport`、1:1 `AgoraSession`（含 `AES-256-GCM2` 加密）、上行 Opus L0 直通、上下行 H.264/VP8 L1 `TrackLocalStaticRTP` 零转码互通与下行音频 Opus 轻转 | 1v1 单聊与 4 人多聊下，H5 与 iOS/Android Native 双向音视频清晰同步；声网侧无密钥暴露；双向关键帧（PLI ⇄ `SendIntraRequest`/`OnIntraRequestReceived`）验证通过 |
| **M2：多聊深度治理与无感重连** | 实现 `PCTransport` 60ms 防抖重协商状态机、Transceiver 槽位复用池、`SubscriptionManager` 按需订阅与大小流切换、30 秒闪断 `SwapResponseSink` + `SyncState` + `ICE Restart`、KMS 对接 | 16 人混合多聊频繁上下麦无 SDP Glare、SDP 体积不膨胀；模拟 Wi-Fi 切 5G 断网恢复后声网频道无退房抖动，1~2 秒内恢复音视频 |
| **M3：异构编码按需转码兜底与弱网自适应** | 实现下行视频编码失配自动切 `EncodedFrameOnly: false` + `VideoTranscodePool`（H.265 -> H.264 CB）、大房间可选混音单轨模式、TWCC 带宽估计联动高低流自动升降级 | Native 端强制开启 H.265 发流时，不支持 H.265 的旧版浏览器仍能平滑观看画面，且同房间其他 H.264 流仍保持零转码直通；30% 弱网丢包下音视频不卡死 |
| **M4：多进程生产集群化与长稳压测** | 拆分 `kk-relay-dispatcher` 与多 `kk-relay-worker` 进程池（UDS 代理 + 多维负载权重调度）、接入 `coturn` 集群、落地 Prometheus 监控大盘与优雅摘流停机脚本 | 单台 16C32G 主机稳定承载 150~200 路并发会话（混合单聊与多聊），72 小时疲劳压测无 Cgo 崩溃、会话归零后进程 RSS 内存平稳回落 |

> 排期说明：具体日期与工期以《中继服务器与H5 SDK工作细项》和《H5语音中继项目时间安排》为准（当前口径为语音一期的极限排期，POC 从 2026-12-16 起）。本节 M1~M4 为技术里程碑，不对应具体日期。M3 的 H.265 → H.264 转码为可选能力，启用时需先确认编码器授权与分发方式；启用前提是 App 端能按通话对象固定发送 H.264。
>
> 注：2.2 节"入口控制"、2.6 节会话凭证与 7.1 节 KMS 要求为评审新增，代码尚未实现。

### 7.4 待确认事项（评审新增，未决定）

1. **`gatewayJwt` / `session_token` 传输方式**：当前经 URL 查询串携带，便于 `Dispatcher` 在反代前验签；候选方案为 `Sec-WebSocket-Protocol` 子协议头。决定前，接入日志必须剥离查询串。
2. **`jti` 核销存储**：多 Worker、多机部署时，建议由 `signal-srv` 统一核销（推荐），或使用共享缓存（Redis `SETNX`，TTL 等于 `exp`）。
3. **`rtcToken` 续期**：需确定续期接口的鉴权方式（建议网关会话凭证 + `callId` 授权），或确认通话时长上限内无需续期。
4. **入口控制共享状态**：多 `Dispatcher` 部署时，"同 `uid` 同频道单会话"与并发限制的共享存储。
5. **声网书面答复**（见报告第五章第 6 项）：Linux 服务端 SDK 开加密时密钥是否外发（含诊断与日志上传）；日志是否含 Token、密钥、salt；每个 H5 连接的计费方式。
6. **`signal-srv` Token 接口成员校验**（`signalsrv.go` 第 127~141 行）：修复状态与线上版本 tag 待确认。
