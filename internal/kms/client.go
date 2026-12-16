package kms

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/kk-rtc/kk-agora-relay-go/internal/config"
)

type EncryptionMode string

const (
	EncryptionNone       EncryptionMode = "NONE"
	EncryptionAES128GCM2 EncryptionMode = "AES_128_GCM2"
	EncryptionAES256GCM2 EncryptionMode = "AES_256_GCM2"
	EncryptionSM4128ECB  EncryptionMode = "SM4_128_ECB"
)

// ChannelCredentials 从业务 KMS 获取的频道加密凭证（仅在 Worker 进程内存中瞬时存活）。
// 声网 rtcToken 不在此结构中：它由业务系统签发并由客户端随入会请求传入。
type ChannelCredentials struct {
	EncryptionMode    EncryptionMode
	EncryptionKey     []byte // 使用 []byte 存储以便 EnableEncryption 后原地擦除
	EncryptionKdfSalt []byte // GCM2 模式下严格为 32 字节
}

// Wipe 在调用声网 EnableEncryption 完成后立即擦除 Go 堆内存中的密钥与盐值
func (c *ChannelCredentials) Wipe() {
	if c == nil {
		return
	}
	clear(c.EncryptionKey)
	clear(c.EncryptionKdfSalt)
	c.EncryptionKey = nil
	c.EncryptionKdfSalt = nil
}

// Provider KMS 客户端抽象接口
type Provider interface {
	AcquireChannelCredentials(ctx context.Context, channelID, uid string, canPublish bool) (*ChannelCredentials, error)
}

type kmsRequest struct {
	ChannelID  string `json:"channelId"`
	UID        string `json:"uid"`
	CanPublish bool   `json:"canPublish"`
}

type kmsResponse struct {
	EncryptionMode    string `json:"encryptionMode"`
	EncryptionKey     string `json:"encryptionKey"`
	EncryptionSaltHex string `json:"encryptionSaltHex"`
}

type mTLSClient struct {
	cfg        config.KMSConfig
	httpClient *http.Client
}

// NewProvider 创建 KMS 凭证客户端（配置了 Endpoint 时启用双向 mTLS 请求，否则回退开发静态提供器）
func NewProvider(cfg config.KMSConfig) (Provider, error) {
	if cfg.Endpoint == "" {
		return &devStaticProvider{cfg: cfg}, nil
	}

	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
	}
	if cfg.TLSCertFile != "" && cfg.TLSKeyFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.TLSCertFile, cfg.TLSKeyFile)
		if err != nil {
			return nil, fmt.Errorf("load kms client cert: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	if cfg.TLSCAFile != "" {
		caPEM, err := os.ReadFile(cfg.TLSCAFile)
		if err != nil {
			return nil, fmt.Errorf("read kms ca cert: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, fmt.Errorf("failed to append kms ca cert")
		}
		tlsCfg.RootCAs = pool
	}

	return &mTLSClient{
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: 5 * time.Second,
			Transport: &http.Transport{
				TLSClientConfig:     tlsCfg,
				MaxIdleConnsPerHost: 16,
			},
		},
	}, nil
}

func (c *mTLSClient) AcquireChannelCredentials(ctx context.Context, channelID, uid string, canPublish bool) (*ChannelCredentials, error) {
	reqBody, err := json.Marshal(kmsRequest{
		ChannelID:  channelID,
		UID:        uid,
		CanPublish: canPublish,
	})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.Endpoint, bytes.NewReader(reqBody))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("kms request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("kms returned status %d: %s", resp.StatusCode, string(msg))
	}

	var parsed kmsResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, fmt.Errorf("decode kms response: %w", err)
	}

	return buildCredentials(parsed.EncryptionMode, parsed.EncryptionKey, parsed.EncryptionSaltHex)
}

type devStaticProvider struct {
	cfg config.KMSConfig
}

// DeriveDevStaticMaterial 与开发态 KMS（endpoint 为空）在未配置显式密钥/盐时的派生规则一致，
// 供 App 测试包与 cmd/kk-poc-token 对齐网关解密参数。
func DeriveDevStaticMaterial(channelID string) (key string, saltHex string) {
	key = "dev-channel-key-" + channelID
	sum := sha256.Sum256([]byte("salt:" + channelID))
	saltHex = hex.EncodeToString(sum[:])
	return key, saltHex
}

func (d *devStaticProvider) AcquireChannelCredentials(_ context.Context, channelID, _ string, _ bool) (*ChannelCredentials, error) {
	key := d.cfg.DevEncryptionKey
	if key == "" && d.cfg.DevEncryptionMode != "" && d.cfg.DevEncryptionMode != string(EncryptionNone) {
		key, _ = DeriveDevStaticMaterial(channelID)
	}
	saltHex := d.cfg.DevEncryptionSalt
	if saltHex == "" && key != "" {
		_, saltHex = DeriveDevStaticMaterial(channelID)
	}
	return buildCredentials(d.cfg.DevEncryptionMode, key, saltHex)
}

func buildCredentials(modeStr, keyStr, saltHex string) (*ChannelCredentials, error) {
	mode := EncryptionMode(modeStr)
	if mode == "" {
		mode = EncryptionNone
	}
	creds := &ChannelCredentials{
		EncryptionMode: mode,
	}
	if mode == EncryptionNone || keyStr == "" {
		creds.EncryptionMode = EncryptionNone
		return creds, nil
	}
	creds.EncryptionKey = []byte(keyStr)
	if saltHex != "" {
		saltBytes, err := hex.DecodeString(saltHex)
		if err != nil {
			creds.Wipe()
			return nil, fmt.Errorf("invalid kms salt hex: %w", err)
		}
		if (mode == EncryptionAES256GCM2 || mode == EncryptionAES128GCM2) && len(saltBytes) != 32 {
			creds.Wipe()
			return nil, fmt.Errorf("encryption kdf salt must be exactly 32 bytes, got %d", len(saltBytes))
		}
		creds.EncryptionKdfSalt = saltBytes
	}
	return creds, nil
}
