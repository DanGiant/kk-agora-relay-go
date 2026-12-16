// Command kk-poc-agora-probe：POC 第 3 步——声网侧对端探针。
// 真实 Server SDK 加密入会后，按 20ms 推送合成 Opus，订阅远端并统计下行 PCM，
// 打印 OnEncryptionError。本周不做 H.264。
//
// Linux x86-64：make build-poc 后运行；无 agora_sdk 标签时走 mock，可本地编译。
package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/kk-rtc/kk-agora-relay-go/internal/agora"
	"github.com/kk-rtc/kk-agora-relay-go/internal/bridge"
	"github.com/kk-rtc/kk-agora-relay-go/internal/config"
	"github.com/kk-rtc/kk-agora-relay-go/internal/kms"
)

func main() {
	var (
		appID      = flag.String("app-id", envOr("AGORA_APP_ID", ""), "Agora App ID")
		token      = flag.String("token", envOr("AGORA_RTC_TOKEN", ""), "预生成 rtcToken")
		channel    = flag.String("channel", envOr("AGORA_CHANNEL", "poc-probe"), "频道名")
		uid        = flag.String("uid", envOr("AGORA_UID", "900101"), "本端 uid")
		stringUID  = flag.Bool("string-uid", false, "UseStringUid")
		encMode    = flag.String("enc-mode", "AES_256_GCM2", "AES_256_GCM2 | AES_128_GCM2 | NONE")
		encKey     = flag.String("enc-key", "", "加密密钥；空则 dev-channel-key-<channel>")
		encSaltHex = flag.String("enc-salt-hex", "", "32B 盐 hex；空则按 channel 派生")
		logPath    = flag.String("log-path", "./logs/agora_probe.log", "SDK 日志路径")
		duration   = flag.Duration("duration", 30*time.Second, "入会后发流时长（0 表示直到 Ctrl-C）")
		timeout    = flag.Duration("timeout", 20*time.Second, "等待 OnConnected 超时")
		toneHz     = flag.Float64("tone-hz", 440, "合成音频率；0 为静音 Opus")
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

	opusEnc, err := bridge.NewOpusEncoder()
	if err != nil {
		log.Fatalf("opus encoder: %v", err)
	}
	defer opusEnc.Close()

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

	var (
		txFrames   atomic.Uint64
		txBytes    atomic.Uint64
		rxFrames   atomic.Uint64
		rxBytes    atomic.Uint64
		encErrors  atomic.Uint64
		intraReqs  atomic.Uint64
		connected  = make(chan struct{}, 1)
		encErrCh   = make(chan int, 8)
		discCh     = make(chan string, 1)
	)

	var sess *agora.Session
	sess, err = agora.NewSession(engine, *channel, *uid, false, agora.SessionCallbacks{
		OnConnected: func() {
			select {
			case connected <- struct{}{}:
			default:
			}
		},
		OnDisconnected: func(reason string) {
			log.Printf("OnDisconnected reason=%s", reason)
			select {
			case discCh <- reason:
			default:
			}
		},
		OnEncryptionError: func(code int) {
			encErrors.Add(1)
			log.Printf("OnEncryptionError code=%d", code)
			select {
			case encErrCh <- code:
			default:
			}
		},
		OnRemoteUserJoined: func(remoteUID string) {
			log.Printf("OnRemoteUserJoined uid=%s; SubscribeAudio", remoteUID)
			if err := sess.SubscribeAudio(remoteUID); err != nil {
				log.Printf("SubscribeAudio uid=%s err=%v", remoteUID, err)
			}
		},
		OnRemoteUserLeft: func(remoteUID string, reason int) {
			log.Printf("OnRemoteUserLeft uid=%s reason=%d", remoteUID, reason)
			_ = sess.UnsubscribeAudio(remoteUID)
		},
		OnPlaybackPCM10ms: func(frame agora.PCM10msAudioFrame) {
			rxFrames.Add(1)
			rxBytes.Add(uint64(len(frame.Data)))
		},
		OnIntraRequestReceived: func() {
			intraReqs.Add(1)
			log.Printf("OnIntraRequestReceived (count=%d)", intraReqs.Load())
		},
	})
	if err != nil {
		log.Fatalf("NewSession: %v", err)
	}

	log.Printf("probe connect channel=%s uid=%s mode=%s", *channel, *uid, *encMode)
	if err := sess.Connect(*token, creds); err != nil {
		log.Fatalf("Connect: %v", err)
	}

	select {
	case <-connected:
		log.Printf("OnConnected")
	case code := <-encErrCh:
		sess.Close()
		log.Fatalf("encryption error before connect: code=%d", code)
	case reason := <-discCh:
		sess.Close()
		log.Fatalf("disconnected before connected: %s", reason)
	case <-time.After(*timeout):
		sess.Close()
		log.Fatalf("timeout waiting OnConnected after %s", *timeout)
	}

	stop := make(chan struct{})
	var stopOnce sync.Once
	requestStop := func(reason string) {
		stopOnce.Do(func() {
			log.Printf("stopping: %s", reason)
			close(stop)
		})
	}
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		if *duration > 0 {
			select {
			case <-sigCh:
				requestStop("signal")
			case <-time.After(*duration):
				requestStop("duration elapsed")
			}
			return
		}
		<-sigCh
		requestStop("signal")
	}()

	go sendOpusLoop(sess, opusEnc, *toneHz, &txFrames, &txBytes, stop)

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
loop:
	for {
		select {
		case <-stop:
			break loop
		case code := <-encErrCh:
			log.Printf("OnEncryptionError (async) code=%d total=%d", code, encErrors.Load())
		case <-ticker.C:
			log.Printf("stats tx_frames=%d tx_bytes=%d rx_pcm_frames=%d rx_bytes=%d enc_errors=%d intra=%d",
				txFrames.Load(), txBytes.Load(), rxFrames.Load(), rxBytes.Load(), encErrors.Load(), intraReqs.Load())
		}
	}

	sess.Close()
	fmt.Printf("agora-probe: done tx_frames=%d rx_pcm_frames=%d enc_errors=%d\n",
		txFrames.Load(), rxFrames.Load(), encErrors.Load())
	if encErrors.Load() > 0 {
		os.Exit(2)
	}
}

func sendOpusLoop(sess *agora.Session, enc bridge.OpusEncoder, toneHz float64, txFrames, txBytes *atomic.Uint64, stop <-chan struct{}) {
	const (
		sampleRate = 48000
		samples    = 960 // 20ms
		channels   = 1
	)
	pcm := make([]byte, samples*2)
	out := make([]byte, 400)
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()

	var phase float64
	step := 2 * math.Pi * toneHz / float64(sampleRate)

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			fillPCM20ms(pcm, toneHz, &phase, step)
			n, err := enc.EncodePCM20ms(pcm, out)
			if err != nil || n <= 0 {
				log.Printf("EncodePCM20ms err=%v n=%d", err, n)
				continue
			}
			payload := make([]byte, n)
			copy(payload, out[:n])
			if err := sess.PushEncodedOpus(payload, sampleRate, samples, channels); err != nil {
				log.Printf("PushEncodedOpus err=%v", err)
				continue
			}
			txFrames.Add(1)
			txBytes.Add(uint64(n))
		}
	}
}

func fillPCM20ms(dst []byte, toneHz float64, phase *float64, step float64) {
	for i := 0; i < len(dst)/2; i++ {
		var sample int16
		if toneHz > 0 {
			// ~-20 dBFS，避免削波
			v := math.Sin(*phase) * 0.1 * 32767
			sample = int16(v)
			*phase += step
			if *phase > 2*math.Pi {
				*phase -= 2 * math.Pi
			}
		}
		binary.LittleEndian.PutUint16(dst[i*2:], uint16(sample))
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
