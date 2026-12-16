.PHONY: all build build-opus build-prod build-poc setup-agora-sdk restore-agora-stub test clean

BIN_DIR := ./bin

all: build

# 默认构建（纯 Go + 内置模拟 SD-RTN 驱动，适用于任意开发机本地联调）
build:
	@mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/kk-relay-dispatcher ./cmd/kk-relay-dispatcher
	go build -o $(BIN_DIR)/kk-relay-worker ./cmd/kk-relay-worker
	go build -o $(BIN_DIR)/kk-poc-join-smoke ./cmd/kk-poc-join-smoke
	go build -o $(BIN_DIR)/kk-poc-agora-probe ./cmd/kk-poc-agora-probe
	go build -o $(BIN_DIR)/kk-poc-token ./cmd/kk-poc-token

# 启用系统 libopus Cgo 编码器构建
build-opus:
	@mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/kk-relay-dispatcher ./cmd/kk-relay-dispatcher
	CGO_ENABLED=1 go build -tags "opus_cgo" -o $(BIN_DIR)/kk-relay-worker ./cmd/kk-relay-worker

# 生产 Linux amd64 构建（链接声网官方 Go SDK + 系统 libopus）
# 须先在 Linux x86-64 上执行 make setup-agora-sdk，并把 go.mod replace 指到 real，
# 或直接使用 make build-poc（推荐 POC / 联调构建路径）。
build-prod:
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o $(BIN_DIR)/kk-relay-dispatcher ./cmd/kk-relay-dispatcher
	CGO_ENABLED=1 GOOS=linux GOARCH=amd64 go build -tags "agora_sdk opus_cgo" -o $(BIN_DIR)/kk-relay-worker ./cmd/kk-relay-worker

# POC：Linux x86-64 拉取真实 SDK、打补丁、make deps，并链接 agora_sdk 构建
build-poc:
	bash ./scripts/build_poc.sh

# 克隆官方 SDK 到 third_party/Agora-Golang-Server-SDK-real 并打关键帧补丁；
# Linux x86-64 上同时执行 make deps。不修改 go.mod。
setup-agora-sdk:
	bash ./scripts/setup_agora_sdk.sh

# 将 go.mod replace 指回 stub（默认本地 mock 构建）
restore-agora-stub:
	go mod edit -replace github.com/AgoraIO-Extensions/Agora-Golang-Server-SDK/v2=./third_party/Agora-Golang-Server-SDK

test:
	go test -v -race ./...

clean:
	rm -rf $(BIN_DIR)
