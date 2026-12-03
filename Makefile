.PHONY: all build build-prod test clean setup-agora-sdk

BIN_DIR := ./bin

all: build

# 默认构建（纯 Go + 内置模拟 SD-RTN 驱动，适用于任意开发机本地联调）
build:
	@mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/kk-relay-dispatcher ./cmd/kk-relay-dispatcher
	go build -o $(BIN_DIR)/kk-relay-worker ./cmd/kk-relay-worker

# 启用系统 libopus Cgo 编码器构建
build-opus:
	@mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/kk-relay-dispatcher ./cmd/kk-relay-dispatcher
	CGO_ENABLED=1 go build -tags "opus_cgo" -o $(BIN_DIR)/kk-relay-worker ./cmd/kk-relay-worker

# 生产 Linux amd64 构建（链接声网官方 Go SDK + 系统 libopus）
build-prod:
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o $(BIN_DIR)/kk-relay-dispatcher ./cmd/kk-relay-dispatcher
	CGO_ENABLED=1 GOOS=linux GOARCH=amd64 go build -tags "agora_sdk opus_cgo" -o $(BIN_DIR)/kk-relay-worker ./cmd/kk-relay-worker

setup-agora-sdk:
	bash ./scripts/setup_agora_sdk.sh

test:
	go test -v -race ./...

clean:
	rm -rf $(BIN_DIR)
