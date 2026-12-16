// Command kk-poc-join-smoke：POC 第 2 步验证——真实 Server SDK 下
// Initialize → EnableEncryption(AES-256-GCM2) → Connect，等待 OnConnected。
//
// 仅在 Linux x86-64 上用 `make build-poc`（-tags agora_sdk）链接真实库后有意义；
// 无标签时走 mock 驱动，可本地验证编译路径。
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/kk-rtc/kk-agora-relay-go/internal/agora"
	"github.com/kk-rtc/kk-agora-relay-go/internal/config"
	"github.com/kk-rtc/kk-agora-relay-go/internal/kms"
)

func main() {
	var (
		appID      = flag.String("app-id", envOr("AGORA_APP_ID", ""), "Agora App ID")
		token      = flag.String("token", envOr("AGORA_RTC_TOKEN", ""), "预生成 rtcToken（控制台或后续 kk-poc-token）")
		channel    = flag.String("channel", envOr("AGORA_CHANNEL", "poc-join-smoke"), "频道名")
		uid        = flag.String("uid", envOr("AGORA_UID", "900001"), "本端 uid")
		stringUID  = flag.Bool("string-uid", false, "UseStringUid")
		encMode    = flag.String("enc-mode", "AES_256_GCM2", "加密模式：AES_256_GCM2 | AES_128_GCM2 | NONE")
		encKey     = flag.String("enc-key", "", "加密密钥；空则用 dev-channel-key-<channel>")
		encSaltHex = flag.String("enc-salt-hex", "", "32 字节盐的 hex；空则按 channel 派生")
		logPath    = flag.String("log-path", "./logs/agora_join_smoke.log", "SDK 日志路径")
		hold       = flag.Duration("hold", 3*time.Second, "OnConnected 后保持连接时长")
		timeout    = flag.Duration("timeout", 20*time.Second, "等待 OnConnected 超时")
	)
	flag.Parse()

	if *appID == "" {
		log.Fatal("missing -app-id / AGORA_APP_ID")
	}
	if *token == "" {
		log.Fatal("missing -token / AGORA_RTC_TOKEN")
	}

	key := *encKey
	if key == "" && *encMode != "NONE" {
		key = "dev-channel-key-" + *channel
	}
	saltHex := *encSaltHex
	if saltHex == "" && key != "" && *encMode != "NONE" {
		sum := sha256.Sum256([]byte("salt:" + *channel))
		saltHex = hex.EncodeToString(sum[:])
	}
	creds, err := buildCreds(*encMode, key, saltHex)
	if err != nil {
		log.Fatalf("credentials: %v", err)
	}

	_ = os.MkdirAll("./logs", 0o755)

	engine := agora.NewDefaultEngine()
	if err := engine.Init(config.AgoraConfig{
		AppID:        *appID,
		UseStringUID: *stringUID,
		LogPath:      *logPath,
	}); err != nil {
		log.Fatalf("Initialize: %v", err)
	}
	defer engine.Shutdown()

	connected := make(chan struct{}, 1)
	encErrCh := make(chan int, 1)
	discCh := make(chan string, 1)

	sess, err := agora.NewSession(engine, *channel, *uid, false, agora.SessionCallbacks{
		OnConnected: func() {
			select {
			case connected <- struct{}{}:
			default:
			}
		},
		OnDisconnected: func(reason string) {
			select {
			case discCh <- reason:
			default:
			}
		},
		OnEncryptionError: func(code int) {
			select {
			case encErrCh <- code:
			default:
			}
		},
	})
	if err != nil {
		log.Fatalf("NewSession: %v", err)
	}

	log.Printf("EnableEncryption+Connect channel=%s uid=%s mode=%s", *channel, *uid, *encMode)
	if err := sess.Connect(*token, creds); err != nil {
		log.Fatalf("Connect: %v", err)
	}

	timer := time.NewTimer(*timeout)
	defer timer.Stop()

	select {
	case <-connected:
		log.Printf("OK OnConnected within %s; holding %s", *timeout, *hold)
		time.Sleep(*hold)
		sess.Close()
		fmt.Println("join-smoke: PASS")
		os.Exit(0)
	case code := <-encErrCh:
		sess.Close()
		log.Fatalf("OnEncryptionError code=%d", code)
	case reason := <-discCh:
		sess.Close()
		log.Fatalf("OnDisconnected before Connected: %s", reason)
	case <-timer.C:
		sess.Close()
		log.Fatalf("timeout waiting OnConnected after %s", *timeout)
	}
}

func buildCreds(mode, key, saltHex string) (*kms.ChannelCredentials, error) {
	creds := &kms.ChannelCredentials{EncryptionMode: kms.EncryptionMode(mode)}
	if mode == "" || mode == string(kms.EncryptionNone) || key == "" {
		creds.EncryptionMode = kms.EncryptionNone
		return creds, nil
	}
	creds.EncryptionKey = []byte(key)
	if saltHex == "" {
		return creds, nil
	}
	salt, err := hex.DecodeString(saltHex)
	if err != nil {
		return nil, fmt.Errorf("enc-salt-hex: %w", err)
	}
	if (creds.EncryptionMode == kms.EncryptionAES256GCM2 || creds.EncryptionMode == kms.EncryptionAES128GCM2) && len(salt) != 32 {
		return nil, fmt.Errorf("salt must be 32 bytes, got %d", len(salt))
	}
	creds.EncryptionKdfSalt = salt
	return creds, nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
