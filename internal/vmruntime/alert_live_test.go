//go:build vmtest

package vmruntime

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/scaling/pressure"
	"github.com/wals5/scaletozero/internal/testutil/vmnodes"
)

// Let a real guest shrink under a running task. Allocate immediately after
// the adjustment, while the next regular sample is several seconds away.
func TestGuestMemoryAlert(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Second)
	defer cancel()
	const initial = 164
	var target atomic.Int64
	target.Store(initial)
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			w.WriteHeader(200)
			return
		}
		val := target.Load()
		fmt.Fprintf(w, `{"memory_mib":%d,"done":%t}`, max(val, 0), val < 0)
	}))
	defer service.Close()
	pair := vmnodes.PairWithInitrd(t, "../../bin/vm/pressure.cpio.gz")
	qemu := os.Getenv("STZ_TEST_QEMU")
	if qemu == "" {
		qemu = "qemu-system-x86_64"
	}
	cfg := Config{Hosts: pair.Hosts, Initial: "a", QEMU: qemu, CPUs: 2, MemoryMiB: 512, Token: protocol.NewID(),
		Args:     []string{"--listen=:9090", "--", "/engine"},
		Env:      []string{"STZ_LOAD_URL=" + strings.Replace(service.URL, "127.0.0.1", "10.0.2.2", 1)},
		Pressure: &pressure.Policy{Min: pressure.Size{CPUs: 2, MemoryMiB: 480}, Interval: 5 * time.Second, DownAfter: 20 * time.Second, Cooldown: 10 * time.Second}}
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	w, err := r.Create(ctx, "alert")
	if err != nil {
		t.Fatal(err)
	}
	if err := poll(ctx, func() (bool, error) {
		s, _ := r.worker.Status(ctx, w)
		return s.Phase == protocol.Ready, nil
	}); err != nil {
		t.Fatal(err)
	}
	task := protocol.Task{ID: "alert", Attempt: protocol.NewID(), Input: "inputs/test"}
	task.Output = protocol.OutputKey(task.ID, task.Attempt)
	done := make(chan error, 1)
	go func() {
		_, err := r.worker.Work(ctx, w, task)
		done <- err
	}()
	await := func(action string) *PressureStatus {
		t.Helper()
		var stats *PressureStatus
		err := poll(ctx, func() (bool, error) {
			select {
			case err := <-done:
				return false, fmt.Errorf("premature exit: %v", err)
			default:
			}
			stats = r.Inventory()[0].Pressure
			return stats.LastAction == action, nil
		})
		if err != nil {
			t.Fatalf("pressure %+v: %v", stats, err)
		}
		return stats
	}
	low := await(pressure.ReduceMemory)
	// Last sample precedes the 32 MiB reduction. Leave roughly 65 MiB
	// in MemAvailable, below the 96 MiB emergency watermark.
	target.Store(initial + low.AvailableMiB - 32 - 65)
	high := await(pressure.GrowMemory)
	if high.MemoryAlerts == 0 || high.OOMKills > 0 || high.Failures > 0 {
		t.Fatalf("no guest-triggered growth or guest failure: low=%+v high=%+v", low, high)
	}
	t.Logf("guest reported low memory, growth after %v with interval %v", high.ChangedAt.Sub(low.ChangedAt), cfg.Pressure.Interval)
	target.Store(-1)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
