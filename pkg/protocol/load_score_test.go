package protocol

import "testing"

func TestComputeLoadScoreIncludesIngress(t *testing.T) {
	base := WorkerStatusReport{ActiveParticipants: 4, ActiveDownlinkTracks: 12}
	withIngress := base
	withIngress.IngressBitrateBps = 12_000_000 // 12 Mbps

	delta := withIngress.ComputeLoadScore() - base.ComputeLoadScore()
	if delta < 5.99 || delta > 6.01 {
		t.Fatalf("ingress contribution=%v, want 6 (0.5 per Mbps)", delta)
	}

	// 参与者数量相同、入口带宽更高的 Worker 评分应更高
	if !(withIngress.ComputeLoadScore() > base.ComputeLoadScore()) {
		t.Fatal("higher ingress must raise load score")
	}
}

func TestIngressFull(t *testing.T) {
	r := WorkerStatusReport{IngressBitrateBps: 500_000_000}
	if r.IngressFull() {
		t.Fatal("unlimited (0) must never be full")
	}
	r.MaxIngressBitrateBps = 500_000_000
	if !r.IngressFull() {
		t.Fatal("at limit must be full")
	}
	r.MaxIngressBitrateBps = 600_000_000
	if r.IngressFull() {
		t.Fatal("below limit must not be full")
	}
}
