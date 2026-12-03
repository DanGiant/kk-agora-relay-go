package rtc

import (
	"fmt"
	"net"

	"github.com/kk-rtc/kk-agora-relay-go/internal/config"
	"github.com/pion/ice/v4"
	"github.com/pion/interceptor"
	"github.com/pion/webrtc/v4"
)

// WebRTCFactory 进程级共享 Pion SettingEngine 与单端口 ICE UDPMux/TCPMux 工厂
type WebRTCFactory struct {
	cfg     config.WebRTCConfig
	udpConn net.PacketConn
	tcpLn   net.Listener
	udpMux  ice.UDPMux
	tcpMux  ice.TCPMux
}

func NewWebRTCFactory(cfg config.WebRTCConfig) (*WebRTCFactory, error) {
	f := &WebRTCFactory{cfg: cfg}

	if cfg.UDPPort >= 0 {
		udpAddr := &net.UDPAddr{IP: net.IPv4zero, Port: cfg.UDPPort}
		udpConn, err := net.ListenUDP("udp4", udpAddr)
		if err != nil {
			return nil, fmt.Errorf("listen ice udp mux on port %d: %w", cfg.UDPPort, err)
		}
		f.udpConn = udpConn
		f.udpMux = webrtc.NewICEUDPMux(nil, udpConn)
	}

	if cfg.TCPPort > 0 {
		tcpAddr := &net.TCPAddr{IP: net.IPv4zero, Port: cfg.TCPPort}
		tcpLn, err := net.ListenTCP("tcp4", tcpAddr)
		if err == nil {
			f.tcpLn = tcpLn
			f.tcpMux = webrtc.NewICETCPMux(nil, tcpLn, 8)
		}
	}

	return f, nil
}

func (f *WebRTCFactory) UDPPort() int {
	if f.udpConn == nil {
		return 0
	}
	if addr, ok := f.udpConn.LocalAddr().(*net.UDPAddr); ok {
		return addr.Port
	}
	return f.cfg.UDPPort
}

func (f *WebRTCFactory) NewPeerConnection(iceServers []webrtc.ICEServer) (*webrtc.PeerConnection, error) {
	me := &webrtc.MediaEngine{}

	// 1. 注册音频编解码器：Opus 第一优先级，G.711 PCMU/PCMA 仅作老旧终端兜底
	if err := me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeOpus,
			ClockRate:   48000,
			Channels:    2,
			SDPFmtpLine: "minptime=10;useinbandfec=1;usedtx=1",
		},
		PayloadType: 111,
	}, webrtc.RTPCodecTypeAudio); err != nil {
		return nil, err
	}
	_ = me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypePCMU, ClockRate: 8000},
		PayloadType:        0,
	}, webrtc.RTPCodecTypeAudio)
	_ = me.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypePCMA, ClockRate: 8000},
		PayloadType:        8,
	}, webrtc.RTPCodecTypeAudio)

	// 2. 注册视频编解码器：优先 H.264 (Constrained Baseline 42e01f + High) 与 VP8，保证零转码互通率最大化
	videoRTCPFB := []webrtc.RTCPFeedback{
		{Type: "goog-remb"},
		{Type: "ccm", Parameter: "fir"},
		{Type: "nack"},
		{Type: "nack", Parameter: "pli"},
		{Type: "transport-cc"},
	}
	videoCodecs := []webrtc.RTPCodecParameters{
		{
			RTPCodecCapability: webrtc.RTPCodecCapability{
				MimeType:     webrtc.MimeTypeH264,
				ClockRate:    90000,
				SDPFmtpLine:  "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f",
				RTCPFeedback: videoRTCPFB,
			},
			PayloadType: 102,
		},
		{
			RTPCodecCapability: webrtc.RTPCodecCapability{
				MimeType:     webrtc.MimeTypeH264,
				ClockRate:    90000,
				SDPFmtpLine:  "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=640032",
				RTCPFeedback: videoRTCPFB,
			},
			PayloadType: 104,
		},
		{
			RTPCodecCapability: webrtc.RTPCodecCapability{
				MimeType:     webrtc.MimeTypeVP8,
				ClockRate:    90000,
				RTCPFeedback: videoRTCPFB,
			},
			PayloadType: 96,
		},
	}
	if f.cfg.EnableH265 {
		videoCodecs = append(videoCodecs, webrtc.RTPCodecParameters{
			RTPCodecCapability: webrtc.RTPCodecCapability{
				MimeType:     webrtc.MimeTypeH265,
				ClockRate:    90000,
				RTCPFeedback: videoRTCPFB,
			},
			PayloadType: 106,
		})
	}
	if f.cfg.EnableAV1 {
		videoCodecs = append(videoCodecs, webrtc.RTPCodecParameters{
			RTPCodecCapability: webrtc.RTPCodecCapability{
				MimeType:     webrtc.MimeTypeAV1,
				ClockRate:    90000,
				RTCPFeedback: videoRTCPFB,
			},
			PayloadType: 45,
		})
	}
	for _, vc := range videoCodecs {
		if err := me.RegisterCodec(vc, webrtc.RTPCodecTypeVideo); err != nil {
			return nil, err
		}
	}

	// 3. 装配 Pion 默认拦截器栈（自动处理上下行 NACK 缓存重传、TWCC 扩展与 RTCP 统计报告）
	ir := &interceptor.Registry{}
	if err := webrtc.RegisterDefaultInterceptors(me, ir); err != nil {
		return nil, err
	}

	se := webrtc.SettingEngine{}
	if f.udpMux != nil {
		se.SetICEUDPMux(f.udpMux)
	}
	if f.tcpMux != nil {
		se.SetICETCPMux(f.tcpMux)
		se.SetNetworkTypes([]webrtc.NetworkType{
			webrtc.NetworkTypeUDP4,
			webrtc.NetworkTypeTCP4,
		})
	}
	if len(f.cfg.NAT1To1IPs) > 0 {
		se.SetNAT1To1IPs(f.cfg.NAT1To1IPs, webrtc.ICECandidateTypeHost)
	}

	api := webrtc.NewAPI(
		webrtc.WithMediaEngine(me),
		webrtc.WithInterceptorRegistry(ir),
		webrtc.WithSettingEngine(se),
	)
	return api.NewPeerConnection(webrtc.Configuration{
		ICEServers:   iceServers,
		SDPSemantics: webrtc.SDPSemanticsUnifiedPlan,
	})
}

func (f *WebRTCFactory) Close() {
	if f.udpMux != nil {
		_ = f.udpMux.Close()
	}
	if f.tcpMux != nil {
		_ = f.tcpMux.Close()
	}
	if f.udpConn != nil {
		_ = f.udpConn.Close()
	}
	if f.tcpLn != nil {
		_ = f.tcpLn.Close()
	}
}
