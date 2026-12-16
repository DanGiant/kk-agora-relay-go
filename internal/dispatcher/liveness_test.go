package dispatcher

import (
	"testing"
	"time"

	"github.com/kk-rtc/kk-agora-relay-go/internal/config"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/protocol"
)

func TestStaticWorkerLivenessFollowsReportTimeout(t *testing.T) {
	cfg := config.DefaultDispatcherConfig()
	cfg.WorkerTimeout = 80 * time.Millisecond
	cfg.StaticWorkers = []config.WorkerEntry{
		{WorkerID: "worker-1", UDSPath: "/tmp/kk-relay-worker-1.sock"},
	}
	d := NewDispatcher(cfg)
	defer d.Close()

	d.mu.RLock()
	n := d.workers["worker-1"]
	alive := d.isAliveLocked(n, time.Now(), cfg.WorkerTimeout)
	d.mu.RUnlock()
	if n == nil || !alive {
		t.Fatal("static worker should be alive right after bootstrap upsert")
	}

	time.Sleep(cfg.WorkerTimeout + 40*time.Millisecond)

	d.mu.RLock()
	alive = d.isAliveLocked(n, time.Now(), cfg.WorkerTimeout)
	d.mu.RUnlock()
	if alive {
		t.Fatal("static worker without fresh report must be treated as dead")
	}

	if _, err := d.selectWorker(false, ""); err != ErrNoAvailableWorker {
		t.Fatalf("selectWorker want ErrNoAvailableWorker, got %v", err)
	}

	d.upsertWorker(protocol.WorkerStatusReport{
		WorkerID:        "worker-1",
		UDSPath:         "/tmp/kk-relay-worker-1.sock",
		MaxParticipants: 30,
	})

	node, err := d.selectWorker(false, "")
	if err != nil {
		t.Fatalf("selectWorker after report: %v", err)
	}
	if node.report.WorkerID != "worker-1" {
		t.Fatalf("unexpected worker %q", node.report.WorkerID)
	}
}
