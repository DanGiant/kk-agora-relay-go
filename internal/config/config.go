package config

import (
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// DispatcherConfig 接入调度进程配置
type DispatcherConfig struct {
	ListenAddr       string        `yaml:"listen_addr"`
	MetricsAddr      string        `yaml:"metrics_addr"`
	JWTSecret        string        `yaml:"jwt_secret"`
	SessionAnchorTTL time.Duration `yaml:"session_anchor_ttl"`
	WorkerTimeout    time.Duration `yaml:"worker_timeout"`
	StaticWorkers    []WorkerEntry `yaml:"static_workers"`
}

type WorkerEntry struct {
	WorkerID string `yaml:"worker_id"`
	UDSPath  string `yaml:"uds_path"`
	HTTPAddr string `yaml:"http_addr"`
}

// WorkerConfig 媒体中继工作进程配置
type WorkerConfig struct {
	WorkerID             string        `yaml:"worker_id"`
	UDSPath              string        `yaml:"uds_path"`
	HTTPListenAddr       string        `yaml:"http_listen_addr"`
	MetricsAddr          string        `yaml:"metrics_addr"`
	DispatcherReportURL  string        `yaml:"dispatcher_report_url"`
	JWTSecret            string        `yaml:"jwt_secret"`
	MaxParticipants      int           `yaml:"max_participants"`
	MaxVideoTranscoders  int           `yaml:"max_video_transcoders"`
	MaxIngressMbps       int           `yaml:"max_ingress_mbps"` // 本 Worker 入口带宽（SD-RTN->网关）软上限，0 表示不限制；超限后不再接收新会话
	ReconnectGracePeriod time.Duration `yaml:"reconnect_grace_period"`
	NegotiateDebounce    time.Duration `yaml:"negotiate_debounce"`
	PingInterval         time.Duration `yaml:"ping_interval"`
	PingTimeout          time.Duration `yaml:"ping_timeout"`
	WebRTC               WebRTCConfig  `yaml:"webrtc"`
	Agora                AgoraConfig   `yaml:"agora"`
	KMS                  KMSConfig     `yaml:"kms"`
	TURN                 TURNConfig    `yaml:"turn"`
}

type WebRTCConfig struct {
	UDPPort    int      `yaml:"udp_port"`
	TCPPort    int      `yaml:"tcp_port"`
	NAT1To1IPs []string `yaml:"nat_1to1_ips"`
	EnableH265 bool     `yaml:"enable_h265"`
	EnableAV1  bool     `yaml:"enable_av1"`
	MTUSize    uint16   `yaml:"mtu_size"`
}

type AgoraConfig struct {
	AppID        string `yaml:"app_id"`
	UseStringUID bool   `yaml:"use_string_uid"`
	AudioMixMode bool   `yaml:"audio_mix_mode"` // 大型多聊可选服务端混音单轨模式
	LogPath      string `yaml:"log_path"`

	// 入口带宽（SD-RTN -> 网关）无法实测时使用的名义码率，单位 kbps；0 表示使用内置默认值
	IngressEstAudioKbps     int `yaml:"ingress_est_audio_kbps"`
	IngressEstVideoHighKbps int `yaml:"ingress_est_video_high_kbps"`
	IngressEstVideoLowKbps  int `yaml:"ingress_est_video_low_kbps"`
}

type KMSConfig struct {
	Endpoint          string `yaml:"endpoint"` // 为空时启用本地静态/开发模式 KMS
	TLSCertFile       string `yaml:"tls_cert_file"`
	TLSKeyFile        string `yaml:"tls_key_file"`
	TLSCAFile         string `yaml:"tls_ca_file"`
	DevStaticAppToken string `yaml:"dev_static_app_token"`
	DevEncryptionMode string `yaml:"dev_encryption_mode"` // "AES_256_GCM2" | "AES_128_GCM2" | "SM4_128_ECB" | "NONE"
	DevEncryptionKey  string `yaml:"dev_encryption_key"`
	DevEncryptionSalt string `yaml:"dev_encryption_salt_hex"` // 64 hex chars = 32 bytes
}

type TURNConfig struct {
	URLs      []string      `yaml:"urls"`
	SharedKey string        `yaml:"shared_key"`
	CredTTL   time.Duration `yaml:"cred_ttl"`
}

func DefaultDispatcherConfig() *DispatcherConfig {
	return &DispatcherConfig{
		ListenAddr:       ":7880",
		MetricsAddr:      ":9090",
		JWTSecret:        "dev-gateway-jwt-secret-change-me",
		SessionAnchorTTL: 45 * time.Second,
		WorkerTimeout:    5 * time.Second,
	}
}

func DefaultWorkerConfig() *WorkerConfig {
	return &WorkerConfig{
		WorkerID:             "worker-1",
		UDSPath:              "/tmp/kk-relay-worker-1.sock",
		HTTPListenAddr:       ":7881",
		MetricsAddr:          ":9091",
		MaxParticipants:      30,
		MaxVideoTranscoders:  4,
		ReconnectGracePeriod: 30 * time.Second,
		NegotiateDebounce:    60 * time.Millisecond,
		PingInterval:         10 * time.Second,
		PingTimeout:          20 * time.Second,
		WebRTC: WebRTCConfig{
			UDPPort: 20001,
			TCPPort: 20001,
			MTUSize: 1200,
		},
		Agora: AgoraConfig{
			AppID:   "dev-agora-app-id",
			LogPath: "./logs/agora_sdk.log",
		},
		KMS: KMSConfig{
			DevEncryptionMode: "AES_256_GCM2",
		},
		TURN: TURNConfig{
			URLs:      []string{"turn:127.0.0.1:3478?transport=udp", "turn:127.0.0.1:3478?transport=tcp"},
			SharedKey: "dev-coturn-shared-secret",
			CredTTL:   12 * time.Hour,
		},
	}
}

func LoadDispatcherConfig(path string) (*DispatcherConfig, error) {
	cfg := DefaultDispatcherConfig()
	if path == "" {
		return cfg, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if err := yaml.Unmarshal(b, cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

func LoadWorkerConfig(path string) (*WorkerConfig, error) {
	cfg := DefaultWorkerConfig()
	if path == "" {
		return cfg, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if err := yaml.Unmarshal(b, cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}
