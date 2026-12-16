// Command kk-poc-token：POC 第 4 步——签发开发用 gatewayJwt，并输出与网关
// devStaticProvider 一致的频道加密密钥与盐（十六进制），供 App 测试包对齐。
package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/kk-rtc/kk-agora-relay-go/internal/auth"
	"github.com/kk-rtc/kk-agora-relay-go/internal/kms"
)

type output struct {
	GatewayJWT         string `json:"gatewayJwt"`
	ChannelID          string `json:"channelId"`
	UID                string `json:"uid"`
	CanPublish         bool   `json:"canPublish"`
	CanSubscribe       bool   `json:"canSubscribe"`
	CanPublishData     bool   `json:"canPublishData"`
	AudioMixMode       bool   `json:"audioMixMode"`
	JTI                string `json:"jti"`
	JWTExpiresAt       string `json:"jwtExpiresAt"`
	EncryptionMode     string `json:"encryptionMode"`
	EncryptionKey      string `json:"encryptionKey"`
	EncryptionSaltHex  string `json:"encryptionSaltHex"`
	EncryptionKeyNote  string `json:"encryptionKeyNote"`
}

func main() {
	var (
		channel      = flag.String("channel", envOr("AGORA_CHANNEL", "poc-probe"), "channelId")
		uid          = flag.String("uid", envOr("AGORA_UID", "h5-1001"), "uid")
		jwtSecret    = flag.String("jwt-secret", envOr("GATEWAY_JWT_SECRET", "dev-gateway-jwt-secret-change-me"), "与 dispatcher/worker jwt_secret 一致")
		ttl          = flag.Duration("ttl", 5*time.Minute, "gatewayJwt 有效期")
		canPublish   = flag.Bool("can-publish", true, "canPublish")
		canSubscribe = flag.Bool("can-subscribe", true, "canSubscribe")
		canPubData   = flag.Bool("can-publish-data", true, "canPublishData")
		audioMix     = flag.Bool("audio-mix-mode", false, "audioMixMode")
		encMode      = flag.String("enc-mode", "AES_256_GCM2", "AES_256_GCM2 | AES_128_GCM2 | NONE")
		encKey       = flag.String("enc-key", "", "显式密钥；空则按 channel 派生（与网关一致）")
		encSaltHex   = flag.String("enc-salt-hex", "", "显式盐 hex；空则按 channel 派生")
		jti          = flag.String("jti", "", "JWT ID；空则随机 UUID")
		text         = flag.Bool("text", false, "人类可读输出（默认 JSON 到 stdout）")
	)
	flag.Parse()

	if *channel == "" || *uid == "" {
		fmt.Fprintln(os.Stderr, "channel and uid are required")
		os.Exit(1)
	}
	if *jwtSecret == "" {
		fmt.Fprintln(os.Stderr, "jwt-secret is required")
		os.Exit(1)
	}

	id := *jti
	if id == "" {
		var b [16]byte
		if _, err := rand.Read(b[:]); err != nil {
			fmt.Fprintf(os.Stderr, "rand jti: %v\n", err)
			os.Exit(1)
		}
		id = hex.EncodeToString(b[:])
	}

	claims := auth.GatewayClaims{
		ChannelID:      *channel,
		UID:            *uid,
		CanPublish:     *canPublish,
		CanSubscribe:   *canSubscribe,
		CanPublishData: *canPubData,
		AudioMixMode:   *audioMix,
		RegisteredClaims: jwt.RegisteredClaims{
			ID: id,
		},
	}
	token, err := auth.SignGatewayJWT(claims, *jwtSecret, *ttl)
	if err != nil {
		fmt.Fprintf(os.Stderr, "sign gatewayJwt: %v\n", err)
		os.Exit(1)
	}

	key := *encKey
	saltHex := *encSaltHex
	note := "explicit"
	if *encMode == string(kms.EncryptionNone) {
		key, saltHex, note = "", "", "NONE"
	} else if key == "" && saltHex == "" {
		key, saltHex = kms.DeriveDevStaticMaterial(*channel)
		note = "derived: key=dev-channel-key-<channel>, salt=sha256(salt:<channel>)"
	} else if key == "" {
		key, _ = kms.DeriveDevStaticMaterial(*channel)
		note = "key derived; salt explicit"
	} else if saltHex == "" {
		_, saltHex = kms.DeriveDevStaticMaterial(*channel)
		note = "key explicit; salt derived"
	}

	exp := time.Now().Add(*ttl).UTC().Format(time.RFC3339)
	out := output{
		GatewayJWT:        token,
		ChannelID:         *channel,
		UID:               *uid,
		CanPublish:        *canPublish,
		CanSubscribe:      *canSubscribe,
		CanPublishData:    *canPubData,
		AudioMixMode:      *audioMix,
		JTI:               id,
		JWTExpiresAt:      exp,
		EncryptionMode:    *encMode,
		EncryptionKey:     key,
		EncryptionSaltHex: saltHex,
		EncryptionKeyNote: note,
	}

	if *text {
		fmt.Printf("gatewayJwt:\n%s\n\n", out.GatewayJWT)
		fmt.Printf("channelId=%s uid=%s jti=%s exp≈%s\n", out.ChannelID, out.UID, out.JTI, out.JWTExpiresAt)
		fmt.Printf("canPublish=%v canSubscribe=%v canPublishData=%v audioMixMode=%v\n",
			out.CanPublish, out.CanSubscribe, out.CanPublishData, out.AudioMixMode)
		fmt.Printf("encryptionMode=%s\nencryptionKey=%s\nencryptionSaltHex=%s\n(%s)\n",
			out.EncryptionMode, out.EncryptionKey, out.EncryptionSaltHex, out.EncryptionKeyNote)
		return
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(out); err != nil {
		fmt.Fprintf(os.Stderr, "encode json: %v\n", err)
		os.Exit(1)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
