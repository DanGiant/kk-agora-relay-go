module github.com/kk-rtc/kk-agora-relay-go

go 1.23.0

require (
	github.com/AgoraIO-Extensions/Agora-Golang-Server-SDK/v2 v2.4.22
	github.com/coder/websocket v1.8.12
	github.com/golang-jwt/jwt/v5 v5.2.1
	github.com/pion/ice/v4 v4.0.6
	github.com/pion/interceptor v0.1.37
	github.com/pion/rtcp v1.2.15
	github.com/pion/rtp v1.8.11
	github.com/pion/sdp/v3 v3.0.10
	github.com/pion/webrtc/v4 v4.0.10
	github.com/prometheus/client_golang v1.20.5
	gopkg.in/yaml.v3 v3.0.1
)

require (
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/klauspost/compress v1.17.9 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/pion/datachannel v1.5.10 // indirect
	github.com/pion/dtls/v3 v3.0.4 // indirect
	github.com/pion/logging v0.2.3 // indirect
	github.com/pion/mdns/v2 v2.0.7 // indirect
	github.com/pion/randutil v0.1.0 // indirect
	github.com/pion/sctp v1.8.35 // indirect
	github.com/pion/srtp/v3 v3.0.4 // indirect
	github.com/pion/stun/v3 v3.0.0 // indirect
	github.com/pion/transport/v3 v3.0.7 // indirect
	github.com/pion/turn/v4 v4.0.0 // indirect
	github.com/prometheus/client_model v0.6.1 // indirect
	github.com/prometheus/common v0.55.0 // indirect
	github.com/prometheus/procfs v0.15.1 // indirect
	github.com/wlynxg/anet v0.0.5 // indirect
	golang.org/x/crypto v0.32.0 // indirect
	golang.org/x/net v0.34.0 // indirect
	golang.org/x/sys v0.29.0 // indirect
	google.golang.org/protobuf v1.34.2 // indirect
)

replace github.com/AgoraIO-Extensions/Agora-Golang-Server-SDK/v2 => ./third_party/Agora-Golang-Server-SDK
