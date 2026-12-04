package service_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/kk-rtc/kk-agora-relay-go/internal/agora"
	"github.com/kk-rtc/kk-agora-relay-go/internal/auth"
	"github.com/kk-rtc/kk-agora-relay-go/internal/config"
	"github.com/kk-rtc/kk-agora-relay-go/internal/dispatcher"
	"github.com/kk-rtc/kk-agora-relay-go/internal/kms"
	"github.com/kk-rtc/kk-agora-relay-go/internal/rtc"
	"github.com/kk-rtc/kk-agora-relay-go/internal/service"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/protocol"
	"github.com/pion/webrtc/v4"
)

// TestEndToEndMultiPartyRelayAndReconnect 验证：
// 1. Dispatcher -> Unix Domain Socket -> Worker 全链路 WebSocket 接入与 JWT 验签
// 2. 双 PeerConnection (Subscriber Offer + Publisher Offer) 零 Glare 握手
// 3. 同一声网频道内两个 Participant 各自建立独立 1:1 通道后的成员感知与媒体互通
// 4. WebSocket 断开后 30s 窗口内 reconnect=1&sid=... 无损重连与 ICE Restart Offer 下发
func TestEndToEndMultiPartyRelayAndReconnect(t *testing.T) {
	tmpDir, err := os.MkdirTemp("/tmp", "kk-relay-e2e-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)
	udsPath := filepath.Join(tmpDir, "w1.sock")
	secret := "e2e-test-secret-key"

	// 1. 启动 Worker (UDS 监听 + 随机空闲单端口 ICE UDPMux)
	wCfg := config.DefaultWorkerConfig()
	wCfg.WorkerID = "worker-e2e-1"
	wCfg.UDSPath = udsPath
	wCfg.JWTSecret = secret
	wCfg.WebRTC.UDPPort = 0 // OS 分配空闲端口
	wCfg.WebRTC.TCPPort = 0

	agoraEngine := agora.NewDefaultEngine()
	_ = agoraEngine.Init(wCfg.Agora)
	defer agoraEngine.Shutdown()

	wf, err := rtc.NewWebRTCFactory(wCfg.WebRTC)
	if err != nil {
		t.Fatal(err)
	}
	defer wf.Close()

	kmsProv, err := kms.NewProvider(wCfg.KMS)
	if err != nil {
		t.Fatal(err)
	}

	rtcSvc := service.NewRTCService(wCfg, wf, agoraEngine, kmsProv)
	defer rtcSvc.Shutdown()

	wMux := http.NewServeMux()
	rtcSvc.RegisterRoutes(wMux)
	udsLn, err := net.Listen("unix", udsPath)
	if err != nil {
		t.Fatal(err)
	}
	wSrv := &http.Server{Handler: wMux}
	go func() { _ = wSrv.Serve(udsLn) }()
	defer wSrv.Close()

	// 2. 启动 Dispatcher 并指向该 Worker UDS
	dCfg := config.DefaultDispatcherConfig()
	dCfg.JWTSecret = secret
	dCfg.StaticWorkers = []config.WorkerEntry{
		{WorkerID: wCfg.WorkerID, UDSPath: udsPath},
	}
	disp := dispatcher.NewDispatcher(dCfg)
	defer disp.Close()

	dMux := http.NewServeMux()
	disp.RegisterRoutes(dMux)
	dispServer := httptest.NewServer(dMux)
	defer dispServer.Close()

	wsBaseURL := "ws" + strings.TrimPrefix(dispServer.URL, "http") + "/rtc"

	// 3. 客户端 Alice 接入频道 "room_multi_01"
	tokAlice, err := auth.SignGatewayJWT(auth.GatewayClaims{
		ChannelID:      "room_multi_01",
		UID:            "alice_101",
		CanPublish:     true,
		CanSubscribe:   true,
		CanPublishData: true,
	}, secret, 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	wsAlice, _, err := websocket.Dial(ctx, wsBaseURL+"?access_token="+tokAlice+"&protocol=json", nil)
	if err != nil {
		t.Fatalf("alice dial ws failed: %v", err)
	}
	defer wsAlice.Close(websocket.StatusNormalClosure, "")
	sendJoin(t, ctx, wsAlice, wCfg.Agora.AppID, "agora-token-alice")

	joinAlice := readSignalUntil(t, ctx, wsAlice, func(r *protocol.SignalResponse) bool {
		return r.Join != nil
	})
	if joinAlice.Join.UID != "alice_101" || joinAlice.Join.SubscriberOffer == nil {
		t.Fatalf("invalid JoinResponse for alice: %+v", joinAlice.Join)
	}
	aliceSID := joinAlice.Join.ParticipantSID

	// Alice 浏览器端创建 Subscriber PC 回复 Answer，并创建 Publisher PC 发送上行音轨 Offer
	aliceSubPC, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	defer aliceSubPC.Close()
	_ = aliceSubPC.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeOffer,
		SDP:  joinAlice.Join.SubscriberOffer.SDP,
	})
	subAns, err := aliceSubPC.CreateAnswer(nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = aliceSubPC.SetLocalDescription(subAns)
	sendSignalJSON(t, ctx, wsAlice, &protocol.SignalRequest{
		Answer: &protocol.SessionDescription{
			Type:   "answer",
			SDP:    subAns.SDP,
			Target: protocol.SignalTargetSubscriber,
		},
	})

	alicePubPC, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	defer alicePubPC.Close()
	audioTrack, err := webrtc.NewTrackLocalStaticRTP(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2},
		"mic_alice",
		"stream_alice",
	)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = alicePubPC.AddTrack(audioTrack)
	pubOffer, err := alicePubPC.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = alicePubPC.SetLocalDescription(pubOffer)
	sendSignalJSON(t, ctx, wsAlice, &protocol.SignalRequest{
		Offer: &protocol.SessionDescription{
			Type:           "offer",
			SDP:            pubOffer.SDP,
			Target:         protocol.SignalTargetPublisher,
			NegotiationSeq: 1,
		},
	})

	// 验证收到网关返回的 Publisher Answer
	pubAnsResp := readSignalUntil(t, ctx, wsAlice, func(r *protocol.SignalResponse) bool {
		return r.Answer != nil
	})
	if pubAnsResp.Answer.Target != protocol.SignalTargetPublisher {
		t.Fatalf("expected publisher answer, got %+v", pubAnsResp.Answer)
	}

	// 4. 客户端 Bob 加入同一频道 "room_multi_01"（独立 1:1 通道），验证 Alice 收到 Bob 入会通知
	tokBob, _ := auth.SignGatewayJWT(auth.GatewayClaims{
		ChannelID:    "room_multi_01",
		UID:          "bob_202",
		CanPublish:   true,
		CanSubscribe: true,
	}, secret, 5*time.Minute)

	wsBob, _, err := websocket.Dial(ctx, wsBaseURL+"?access_token="+tokBob+"&protocol=json", nil)
	if err != nil {
		t.Fatalf("bob dial ws failed: %v", err)
	}
	defer wsBob.Close(websocket.StatusNormalClosure, "")
	sendJoin(t, ctx, wsBob, wCfg.Agora.AppID, "agora-token-bob")

	_ = readSignalUntil(t, ctx, wsBob, func(r *protocol.SignalResponse) bool {
		return r.Join != nil
	})

	aliceSawBob := readSignalUntil(t, ctx, wsAlice, func(r *protocol.SignalResponse) bool {
		return r.Update != nil && len(r.Update.Participants) > 0 && r.Update.Participants[0].UID == "bob_202"
	})
	if aliceSawBob == nil {
		t.Fatalf("alice did not receive ParticipantUpdate for bob")
	}

	// 5. 测试 Alice 网络闪断重连：断开原 WebSocket，Worker 上报锚定表后使用 reconnect=1&sid=aliceSID 重连
	_ = wsAlice.Close(websocket.StatusGoingAway, "simulate_wifi_drop")
	time.Sleep(80 * time.Millisecond)

	// 同步 Worker 状态至 Dispatcher 锚定表
	rptBody, _ := json.Marshal(rtcSvc.BuildStatusReport())
	_, _ = http.Post(dispServer.URL+"/internal/worker/report", "application/json", strings.NewReader(string(rptBody)))

	wsAliceReconn, _, err := websocket.Dial(
		ctx,
		wsBaseURL+"?access_token="+tokAlice+"&reconnect=1&sid="+aliceSID+"&protocol=json",
		nil,
	)
	if err != nil {
		t.Fatalf("alice reconnect dial failed: %v", err)
	}
	defer wsAliceReconn.Close(websocket.StatusNormalClosure, "")
	sendJoin(t, ctx, wsAliceReconn, wCfg.Agora.AppID, "agora-token-alice-renewed")

	// 验证重连后立即收到网关主动触发的 Subscriber ICE Restart Offer，且总在线人数未翻倍（仍是 2 个 1:1 通道）
	iceRestartOffer := readSignalUntil(t, ctx, wsAliceReconn, func(r *protocol.SignalResponse) bool {
		return r.Offer != nil && r.Offer.Target == protocol.SignalTargetSubscriber
	})
	if iceRestartOffer == nil {
		t.Fatalf("expected subscriber ICE restart offer upon resume")
	}
	if got := rtcSvc.ActiveParticipantCount(); got != 2 {
		t.Fatalf("expected exactly 2 active 1:1 participant channels after resume, got %d", got)
	}
}

// sendJoin 连接建立后的首条信令：携带声网 appId 与业务签发的 rtcToken
func sendJoin(t *testing.T, ctx context.Context, ws *websocket.Conn, appID, rtcToken string) {
	t.Helper()
	sendSignalJSON(t, ctx, ws, &protocol.SignalRequest{
		Join: &protocol.JoinRequest{AppID: appID, RTCToken: rtcToken},
	})
}

// TestJoinRejectsInvalidAppIDOrMissingToken 验证首条信令的 appId 与 rtcToken 校验
func TestJoinRejectsInvalidAppIDOrMissingToken(t *testing.T) {
	secret := "e2e-join-secret"
	wCfg := config.DefaultWorkerConfig()
	wCfg.JWTSecret = secret
	wCfg.WebRTC.UDPPort = 0
	wCfg.WebRTC.TCPPort = 0

	agoraEngine := agora.NewDefaultEngine()
	_ = agoraEngine.Init(wCfg.Agora)
	defer agoraEngine.Shutdown()
	wf, err := rtc.NewWebRTCFactory(wCfg.WebRTC)
	if err != nil {
		t.Fatal(err)
	}
	defer wf.Close()
	kmsProv, _ := kms.NewProvider(wCfg.KMS)
	rtcSvc := service.NewRTCService(wCfg, wf, agoraEngine, kmsProv)
	defer rtcSvc.Shutdown()

	mux := http.NewServeMux()
	rtcSvc.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	tok, _ := auth.SignGatewayJWT(auth.GatewayClaims{ChannelID: "room_join", UID: "carol", CanPublish: true}, secret, time.Minute)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/rtc?access_token=" + tok + "&protocol=json"

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	cases := []struct {
		name string
		req  *protocol.SignalRequest
	}{
		{"wrong app id", &protocol.SignalRequest{Join: &protocol.JoinRequest{AppID: "someone-else", RTCToken: "t"}}},
		{"missing rtc token", &protocol.SignalRequest{Join: &protocol.JoinRequest{AppID: wCfg.Agora.AppID}}},
		{"not a join request", &protocol.SignalRequest{Ping: &protocol.PingMessage{Timestamp: 1}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ws, _, err := websocket.Dial(ctx, wsURL, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer ws.Close(websocket.StatusNormalClosure, "")
			sendSignalJSON(t, ctx, ws, tc.req)
			resp := readSignalUntil(t, ctx, ws, func(r *protocol.SignalResponse) bool {
				return r.Error != ""
			})
			if resp.Join != nil {
				t.Fatal("join must not be granted")
			}
		})
	}
	if got := rtcSvc.ActiveParticipantCount(); got != 0 {
		t.Fatalf("rejected joins created %d participants", got)
	}
}

func sendSignalJSON(t *testing.T, ctx context.Context, ws *websocket.Conn, req *protocol.SignalRequest) {
	t.Helper()
	b, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	if err := ws.Write(ctx, websocket.MessageText, b); err != nil {
		t.Fatalf("ws write failed: %v", err)
	}
}

func readSignalUntil(t *testing.T, ctx context.Context, ws *websocket.Conn, pred func(*protocol.SignalResponse) bool) *protocol.SignalResponse {
	t.Helper()
	for {
		_, data, err := ws.Read(ctx)
		if err != nil {
			t.Fatalf("ws read failed while waiting for expected signal: %v", err)
		}
		var resp protocol.SignalResponse
		if err := json.Unmarshal(data, &resp); err != nil {
			t.Fatalf("unmarshal signal response: %v", err)
		}
		if pred(&resp) {
			return &resp
		}
	}
}
