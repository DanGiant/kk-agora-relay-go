# kk-agora-relay-go

面向 Web / H5 客户端的 **声网（Agora）服务端 WebRTC 中继接入服务**。

浏览器只需通过 WebSocket 信令 + 原生 `RTCPeerConnection` 接入本服务，即可与声网频道内的 iOS / Android / Windows / macOS Native 客户端及其他 H5 客户端实时互通。浏览器端无需集成声网 Web SDK，也不接触声网加密密钥（`EncryptionKey`、`EncryptionKdfSalt`）。声网 `rtcToken` 由业务系统签发，客户端仅在入会首帧 `join` 中携带。

> 本项目**不是 SFU**。每个接入的 Participant 独占一条声网服务端连接（`RtcConnection`），单聊与多聊采用完全相同的模型，音视频媒体在能直通时按 RTP 包直接转发，仅在编解码不兼容时才转码。

设计细节见 [`docs/kk-agora-relay-go-design.md`](docs/kk-agora-relay-go-design.md)，上游总体方案见 [`docs/webrtc-gateway-implementation-plan.md`](docs/webrtc-gateway-implementation-plan.md)。

---

## 核心特性

- **1 Participant ⇄ 1 声网频道连接**：无本地 `Room` 与 SFU 扇出，天然无自环回声，水平扩容无房间亲和性。
- **双 PeerConnection 架构**（借鉴 [livekit-server](https://github.com/livekit/livekit)）：`Subscriber PC`（服务端发 Offer）与 `Publisher PC`（客户端发 Offer）分离，消除 SDP Glare；内置 60ms 防抖重协商状态机、Trickle ICE 乱序缓冲与 Transceiver 槽位复用。
- **直通优先，按需转码**：
  - 上行 Opus：RTP 净荷零解码直推声网（L0）。
  - 上下行 H.264 / VP8：RTP 解包组帧或同编码直封 RTP，零解码（L1）。
  - 异构编码（如远端 H.265 而浏览器仅支持 H.264）：按远端 UID 自动切换为声网内置解码 + H.264 重编码（L2），受 Worker 并发配额保护。
  - 下行音频：声网输出的 10ms PCM 经 libopus 编码为 Opus 下发。
  - G.711（PCMU / PCMA）上行：查表转码兜底。
- **30 秒闪断恢复**：WebSocket 断开后保留声网连接 30 秒，客户端携 `sid` 重连即可原子替换信令通道并执行 ICE Restart，同时支持 `SyncState` 补发遗漏信令。
- **安全隔离**：频道密钥仅在 Worker 进程内存中短暂存活，调用 `EnableEncryption` 后立即清零；TURN 凭证采用 coturn 临时 HMAC 方式签发。
- **多进程部署**：纯 Go 的 `kk-relay-dispatcher` 负责验签、选路与重连锚定，通过 Unix Domain Socket 反向代理到多个 `kk-relay-worker`（每进程一个声网全局单例，规避 Cgo 与 C++ 全局状态的故障扩散）。
- **可观测性**：内置 Prometheus 指标（`/metrics`），包括活跃 Participant、直通/转码模式计数、ICE 连接耗时、P0 级加密错误等。

---

## 目录结构

```text
kk-agora-relay-go/
├── cmd/
│   ├── kk-relay-dispatcher/   # 接入调度进程（纯 Go，无 Cgo）
│   └── kk-relay-worker/       # 媒体中继工作进程（Pion + 声网 SDK）
├── internal/
│   ├── agora/                 # 声网 SDK 封装：会话、节流器、Cgo 驱动 / 模拟驱动
│   ├── auth/                  # gatewayJwt 验签与 TURN 临时凭证
│   ├── bridge/                # 音视频中继与转码：Opus/G.711、H.264/VP8、L2 转码池
│   ├── config/                # YAML 配置结构与默认值
│   ├── dispatcher/            # Worker 注册、负载选路、sid 锚定、反向代理
│   ├── kms/                   # 业务 KMS 客户端（mTLS）与开发模式静态凭证
│   ├── metrics/               # Prometheus 指标定义
│   ├── rtc/                   # Participant、双 PCTransport、信令管道、订阅管理
│   └── service/               # /rtc WebSocket 接入、Worker HTTP/UDS 服务
├── pkg/
│   ├── pool/                  # 分级 sync.Pool 缓冲池（Cgo 回调深拷贝用）
│   └── protocol/              # 信令结构体、JSON/二进制编解码、StreamID 命名规范
├── api/proto/                 # 信令 Protobuf 定义（当前仅作为 schema 参考，见下文说明）
├── configs/                   # dispatcher.yaml / worker.yaml 示例配置
├── scripts/
│   └── setup_agora_sdk.sh     # 拉取声网官方 Go SDK 并打入关键帧回调补丁
├── third_party/
│   └── Agora-Golang-Server-SDK/  # 声网 SDK 占位模块（见下文）
├── docs/                      # 设计文档
├── Makefile
└── go.mod
```

---

## 环境要求

| 项目 | 要求 |
| --- | --- |
| Go | `1.23+`（`go.mod` 中声明 `go 1.23.0`） |
| 操作系统（默认构建） | macOS / Linux 均可，用于本地开发与测试 |
| 操作系统（生产） | Linux `x86-64`，glibc `>= 2.28` |
| libopus（可选） | 使用 `opus_cgo` 构建标签时需要，`pkg-config opus` 可用 |
| 声网原生动态库（生产） | 使用 `agora_sdk` 构建标签时需要，见下文 |

---

## 快速开始

### 1. 构建与测试（默认模式，无需声网动态库）

```bash
make build      # 构建 dispatcher 与 worker 到 ./bin
make test       # go test -v -race ./...
```

默认构建使用 `internal/agora/driver_mock.go`：在进程内模拟声网 SD-RTN 的频道内转发，足以驱动完整的信令、双 PC 协商、媒体中继和断线重连链路，适合本地联调与 CI。

### 2. 启用 libopus 编码器

```bash
make build-opus
```

### 3. 启动本地联调环境

启动 Dispatcher（默认监听 `:7880`，指标 `:9090`）：

```bash
./bin/kk-relay-dispatcher -config configs/dispatcher.yaml
```

启动 Worker（默认 UDS `/tmp/kk-relay-worker-1.sock`，HTTP `:7881`，ICE UDP 端口 `20001`）：

```bash
./bin/kk-relay-worker -config configs/worker.yaml
```

Worker 会周期性向 Dispatcher 上报负载（`dispatcher_report_url`），Dispatcher 据此进行选路。`dispatcher.yaml` 中的 `static_workers` 可用于在不启用上报时直接指定 Worker。

---

## 接入协议概览

### 接入 URL

```text
wss://<gateway-domain>/rtc?access_token=<gatewayJwt>&protocol=proto&auto_subscribe=1&sdk=kk-h5&version=1.0.0
```

断线重连时附加：

```text
&reconnect=1&sid=<participantSid>
```

- `access_token` 也可通过 `Authorization: Bearer <token>` 头传递。
- `protocol` 取值 `proto`（默认，二进制帧）或 `json`（文本帧，便于调试）。
- `auto_subscribe=0` 时进入按需订阅模式，由客户端通过 `subscription` 信令指定订阅对象。

### 入会首帧 `join`（必需）

声网 `rtcToken` 由业务系统签发，与 `gatewayJwt` 一同下发给客户端。**不放在 URL 中**，而是在 WebSocket 建立后的第一条信令发送：

```json
{ "join": { "appId": "<声网 App ID>", "rtcToken": "<业务签发的 rtcToken>" } }
```

- 必须在连接建立后 10 秒内发送，且必须是第一条信令；否则返回 `error` 并关闭连接。
- `appId` 必须与中继配置 `agora.app_id` 完全一致，否则拒绝。
- `rtcToken` 不能为空；它的 `uid` 必须与 `gatewayJwt` 的 `uid` 一致，由声网服务端校验。
- 新建会话与闪断重连都需要发送。重连时携带的 `rtcToken` 会用于续期。
- Token 过期前，客户端向业务系统重新获取后发送 `{ "refreshRtcToken": "<新 rtcToken>" }`，中继调用 `RenewToken`。

### gatewayJwt 声明

| 字段 | 说明 |
| --- | --- |
| `channelId` | 声网频道名（必填） |
| `uid` | 当前用户在声网频道中的 UID（必填） |
| `canPublish` | 是否允许上行发布音视频 |
| `canSubscribe` | 是否允许订阅远端音视频 |
| `canPublishData` | 是否允许通过 DataChannel 发送频道消息 |
| `audioMixMode` | 大房间混音单轨模式（可选） |

JWT 使用 HMAC-SHA256 签名，密钥由 `jwt_secret` 配置。

### 主要信令

| 方向 | 消息 | 作用 |
| --- | --- | --- |
| S → C | `join` | 首包，返回 `participantSid`、ICE Servers、初始 Subscriber Offer、已在房成员 |
| C ⇄ S | `offer` / `answer` | 按 `target`（`PUBLISHER` / `SUBSCRIBER`）分别协商 |
| C ⇄ S | `trickle` | 增量 ICE 候选 |
| C → S | `addTrack` / `mute` | 上行轨道声明与静音控制 |
| C → S | `subscription` / `trackSetting` | 按需订阅与视频高低流切换 |
| S → C | `update` | 远端成员进出与发布状态变化 |
| S → C | `speakersChanged` / `subscribedQuality` / `streamStateUpdate` | 说话人、码率建议、降级提示 |
| C → S | `syncState` | 重连后上报已接收序号，服务端补发遗漏信令 |
| C ⇄ S | `ping` / `pong` | 心跳，建议间隔 10s，超时 20s |

### 媒体轨道命名

下行远端轨道使用确定性命名，便于浏览器直接从 `ontrack` 事件识别归属用户：

- `MediaStream.id = agora_<remoteUid>`
- `MediaStreamTrack.id = tr_<remoteUid>_<audio|video>`

---

## 配置说明

完整示例见 [`configs/worker.yaml`](configs/worker.yaml) 与 [`configs/dispatcher.yaml`](configs/dispatcher.yaml)。关键项：

| 配置项 | 说明 |
| --- | --- |
| `jwt_secret` | gatewayJwt 验签密钥，Dispatcher 与 Worker 必须一致 |
| `webrtc.udp_port` / `tcp_port` | 单端口 ICE UDPMux / TCPMux 监听端口 |
| `webrtc.nat_1to1_ips` | 部署在 NAT 后方时宣告的公网 IP |
| `webrtc.enable_h265` / `enable_av1` | 是否在 SDP 中协商 H.265 / AV1 |
| `max_participants` | 单 Worker 最大并发 Participant 数 |
| `max_video_transcoders` | 单 Worker 最大并发 L2 视频转码路数 |
| `reconnect_grace_period` | 闪断保活窗口，默认 `30s` |
| `negotiate_debounce` | Subscriber PC 防抖合并窗口，默认 `60ms` |
| `agora.app_id` | 声网 App ID |
| `agora.audio_mix_mode` | 是否启用大房间混音单轨模式 |
| `kms.endpoint` | 业务 KMS 地址；为空时使用 `dev_*` 开发静态凭证 |
| `turn.*` | coturn 地址与 `shared_key`，用于签发临时凭证 |

---

## 生产部署

### 1. 拉取并修补声网官方 Go SDK

```bash
make setup-agora-sdk
```

脚本会下载官方 `Agora-Golang-Server-SDK` tag 源码包（默认 `v2.4.22`）到 `third_party/Agora-Golang-Server-SDK-real/`（**不入库**），并在 `go_sdk/rtc/type_convert.go` 的 `CLocalUserObserver()` 中补齐 `on_intra_request_received` 函数指针绑定（上游已知缺陷，否则远端 Native 客户端请求关键帧时 Go 层收不到回调）。仓库内 `third_party/Agora-Golang-Server-SDK/` 仍保留 stub，供默认纯 Go 构建；`go.mod` 的 `replace` 默认指向 stub。

在 **Linux x86-64** 上，脚本会继续执行上游 `make deps`，下载原生 `agora_sdk/` 动态库。macOS / 其他架构只做下载与补丁，跳过 `make deps`。

### 2. POC / 生产构建

POC（推荐，仅 Linux x86-64；内部会先跑 setup，并临时把 `replace` 切到 real）：

```bash
make build-poc
```

生产交叉编译（需已在 Linux 构建机准备好 real SDK 与依赖）：

```bash
make build-prod
```

### 3. 运行时注意事项

- 运行 Worker 前需设置 `LD_LIBRARY_PATH` 包含声网 `agora_sdk` 目录，或将其写入 `/etc/ld.so.conf.d/` 并执行 `ldconfig`。
- 建议设置 `GOMEMLIMIT`（如 `1536MiB`）与 `GOMAXPROCS`，因声网 C++ 内存不计入 Go 堆。
- Worker 收到 `SIGTERM` 后会先关闭全部 Participant，再等待约 2.5 秒后释放声网全局单例，请保证进程管理器的停止超时大于 5 秒。
- 生产环境必须将 `kms.endpoint` 指向业务 KMS 并配置 mTLS 证书，禁止使用 `dev_*` 静态密钥。

---

## 当前实现状态与已知限制

请在使用前阅读以下说明，避免误判：

1. **声网 SDK 占位模块**：`third_party/Agora-Golang-Server-SDK` 当前仅包含与声网官方 API 对齐的**接口存根**（`agoraservice_stub.go`），用于在没有原生库的机器上完成编译与类型校验。使用 `agora_sdk` 标签构建前，必须先执行 `make setup-agora-sdk` 替换为官方实现，否则 `Initialize` 会返回错误。
2. **默认驱动为模拟实现**：未加 `agora_sdk` 标签时，`internal/agora/driver_mock.go` 模拟声网云端转发，不连接真实声网服务。
3. **信令编码**：`api/proto/*.proto` 目前仅作为协议 schema 参考，尚未接入 `protoc` 代码生成。`protocol=proto` 模式下的二进制帧实际是“魔数 + 可选 gzip + JSON”的封装，待生成 `pb.go` 后再替换为真正的 Protobuf 编解码。
4. **KMS 开发模式**：`kms.endpoint` 为空时使用本地静态密钥，仅用于联调。
5. **H.265 / AV1**：协商与 L2 转码路径已实现框架，默认 L2 转码器为内置最小 H.264 帧生成器（用于打通回退状态机）。生产需通过 `bridge.RegisterH264EncoderFactory` 注入 OpenH264 或硬件编码器实现。
6. **Simulcast 与 DataChannel**：上行 Simulcast 按 RID 区分大小流已实现，下行 DataChannel 与声网 DataStream 的双向透传已接入，但尚缺端到端压测覆盖。

---

## 测试

```bash
go test ./...                          # 单元测试 + 端到端测试
go test -race ./...                    # 竞态检测
go test -tags opus_cgo ./internal/bridge/...   # 启用 libopus 的音频测试
```

当前测试覆盖：

- `internal/bridge`：Opus TOC 解析、关键帧请求 1 秒节流合并、H.264 直通与 H.265 自动回退转码。
- `internal/service`：端到端场景，包括 JWT 接入、首帧 `join` 下发声网 `rtcToken`、双 PC 协商、双用户入房通知，以及 30 秒窗口内的 `sid` 闪断重连与 ICE Restart；并验证错误 `appId`、缺失 Token、非 `join` 首帧会被拒绝且不创建会话。

---

## 监控指标

Worker 与 Dispatcher 均在 `/metrics` 暴露 Prometheus 指标，指标前缀为 `kk_relay_`，主要包括：

| 指标 | 含义 |
| --- | --- |
| `active_participants` | 当前活跃 Participant 数 |
| `active_agora_connections` | 当前活跃声网 RtcConnection 数 |
| `reconnecting_participants` | 处于 30 秒保活窗口的 Participant 数 |
| `media_tracks_active{dir,kind,mode}` | 各方向、类型、处理模式（`l0_direct` / `l1_repacket` / `l2_transcode`）的活跃管线数 |
| `pion_ice_connect_duration_ms` | ICE 连接建立耗时直方图 |
| `uplink_frame_drop_wait_keyframe_total` | 因丢包丢弃并等待关键帧的上行帧数 |
| `agora_encryption_errors_total` | 声网加密错误计数，大于 0 应触发 P0 告警 |
| `transcode_quota_rejected_total` | 转码配额拒绝次数 |
| `agora_ingress_bitrate_bps{kind}` | Worker 入口带宽（SD-RTN → 网关），按 `audio` / `video` 分，等于所有订阅码率之和 |
| `agora_ingress_duplicate_bitrate_bps` | 同频道同一路流被多个本地连接重复拉取多出的入口带宽（`sum - max`），衡量“每人一连接”模型的带宽放大 |
| `agora_subscriptions_active{kind}` | 当前订阅数，`kind` 为 `audio` / `video_high` / `video_low` |
| `agora_ingress_video_bytes_total` | 实测的声网视频入口字节数（仅 L1 `EncodedFrameOnly` 订阅） |

入口带宽已纳入负载评分（每 1 Mbps 计 0.5 分）；配置 `max_ingress_mbps` 后，Worker 入口带宽达到上限时 Dispatcher 不再向其分配新会话（已有会话与闪断重连不受影响）。码率口径：L1 视频为实测 EWMA；音频与 L2 YUV 视频因 SDK 已解码无法实测，按 `agora.ingress_est_*_kbps` 名义值计。

---

## 许可证

待定。
