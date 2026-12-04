//go:build !agora_sdk

package agora

import (
	"sync"
	"testing"
	"time"

	"github.com/kk-rtc/kk-agora-relay-go/internal/kms"
)

type pcmRecorder struct {
	mu     sync.Mutex
	frames []PCM10msAudioFrame
}

func (r *pcmRecorder) add(f PCM10msAudioFrame) {
	r.mu.Lock()
	r.frames = append(r.frames, f)
	r.mu.Unlock()
}

func (r *pcmRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.frames)
}

func (r *pcmRecorder) firstUID() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.frames[0].RemoteUID
}

func newMixTestPair(t *testing.T, mix bool) (listener, speaker *Session, rec *pcmRecorder) {
	t.Helper()
	engine := NewDefaultEngine()
	rec = &pcmRecorder{}

	var err error
	listener, err = NewSession(engine, "ch", "listener", mix, SessionCallbacks{OnPlaybackPCM10ms: rec.add})
	if err != nil {
		t.Fatal(err)
	}
	speaker, err = NewSession(engine, "ch", "speaker", false, SessionCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []*Session{listener, speaker} {
		if err := s.Connect("test-token", &kms.ChannelCredentials{}); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { listener.Close(); speaker.Close() })
	return listener, speaker, rec
}

// 回归：混音模式也必须显式订阅，否则 OnPlaybackAudioFrame 收不到任何远端音频
func TestAudioMixModeRequiresExplicitSubscription(t *testing.T) {
	listener, speaker, rec := newMixTestPair(t, true)
	pcm := make([]byte, 960)

	_ = speaker.PushPCM10ms(pcm, 48000, 480, 1)
	if n := rec.count(); n != 0 {
		t.Fatalf("received %d frames before subscribing, want 0", n)
	}

	if err := listener.SubscribeAudio("speaker"); err != nil {
		t.Fatal(err)
	}
	_ = speaker.PushPCM10ms(pcm, 48000, 480, 1)
	deadline := time.Now().Add(time.Second)
	for rec.count() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if rec.count() != 1 {
		t.Fatalf("received %d frames after subscribing, want 1", rec.count())
	}
	if uid := rec.firstUID(); uid != "" {
		t.Fatalf("mixed frame RemoteUID=%q, want empty", uid)
	}

	if got := listener.IngressSnapshot(); got.AudioSubs != 1 {
		t.Fatalf("ingress audio subs=%d, want 1", got.AudioSubs)
	}

	_ = listener.UnsubscribeAudio("speaker")
	_ = speaker.PushPCM10ms(pcm, 48000, 480, 1)
	time.Sleep(50 * time.Millisecond)
	if rec.count() != 1 {
		t.Fatalf("received frames after unsubscribe: %d, want still 1", rec.count())
	}
	if got := listener.IngressSnapshot(); got.AudioSubs != 0 {
		t.Fatalf("ingress audio subs after unsubscribe=%d, want 0", got.AudioSubs)
	}
}

// Session 的视频订阅与实测字节应进入入口带宽快照
func TestSessionIngressTracksEncodedVideo(t *testing.T) {
	engine := NewDefaultEngine()
	var got sync.WaitGroup
	got.Add(1)
	var once sync.Once

	listener, err := NewSession(engine, "ch", "listener", false, SessionCallbacks{
		OnEncodedVideoFrame: func(EncodedVideoFrame) { once.Do(got.Done) },
	})
	if err != nil {
		t.Fatal(err)
	}
	speaker, err := NewSession(engine, "ch", "speaker", false, SessionCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []*Session{listener, speaker} {
		if err := s.Connect("test-token", &kms.ChannelCredentials{}); err != nil {
			t.Fatal(err)
		}
	}
	defer listener.Close()
	defer speaker.Close()

	if err := listener.SubscribeVideo("speaker", VideoSubOptions{StreamType: VideoStreamHigh, EncodedFrameOnly: true}); err != nil {
		t.Fatal(err)
	}
	_ = speaker.PushEncodedVideo(make([]byte, 4000), VideoCodecH264, true, 640, 360, 30, VideoStreamHigh)
	got.Wait()

	snap := listener.IngressSnapshot()
	if snap.VideoHighSubs != 1 || len(snap.Streams) != 1 || snap.Streams[0].RemoteUID != "speaker" {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}

	_ = listener.UnsubscribeVideo("speaker")
	if snap := listener.IngressSnapshot(); snap.VideoHighSubs != 0 {
		t.Fatalf("video subs after unsubscribe=%d, want 0", snap.VideoHighSubs)
	}
}
