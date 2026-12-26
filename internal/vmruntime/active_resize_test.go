package vmruntime

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/scaling/pressure"
	"github.com/wals5/scaletozero/internal/workerclient"
)

func TestBoundedActiveReclaim(t *testing.T) {
	base := pressure.Sample{Size: pressure.Size{CPUs: 2, MemoryMiB: 512}, Active: 1, Admissions: 1, AvailableMiB: 375, FreeMiB: 320, At: time.Now(), TotalTicks: 100}
	for _, tc := range []struct {
		name string
		want []int64
	}{
		{"success", []int64{496, 480}},
		{"initial veto", nil},
		{"new task", []int64{496, 640}},
		{"direct reclaim", []int64{496, 640}},
		{"task completed", []int64{496, 640}},
		{"oom kill", []int64{496, 640}},
		{"lost free pages", []int64{496, 480, 640}},
		{"canceled while settling", []int64{496, 480, 640}},
		{"unexpected balloon", []int64{496, 640}},
		{"lost telemetry", []int64{496, 640}},
		{"uncertain command", []int64{496, 640}},
		{"late allocation", []int64{496, 480, 640}},
		{"canceled", []int64{496, 640}},
		{"rollback failure", []int64{496, 640}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := base
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var writes []int64
			var reads int
			fault := errors.New("injected fault")
			rollback := errors.New("could not restore memory")
			if tc.name == "initial veto" {
				current.AvailableMiB = 100
			}
			set := func(ctx context.Context, target int64) error {
				if ctx.Err() != nil {
					t.Fatal("canceled rollback", ctx.Err())
				}
				writes = append(writes, target)
				if target == 640 && tc.name == "rollback failure" {
					return rollback
				}
				if target == 496 && tc.name == "uncertain command" {
					return fault
				}
				current.MemoryMiB = target
				current.AvailableMiB = base.AvailableMiB + target - base.MemoryMiB
				return nil
			}
			observe := func(ctx context.Context) (pressure.Sample, error) {
				reads++
				switch tc.name {
				case "new task":
					current.Admissions++
				case "task completed":
					current.Active = 0
				case "oom kill":
					current.OOMKills++
				case "lost free pages":
					if reads == 2 {
						current.FreeMiB = 95
					}
				case "canceled while settling":
					if reads == 2 {
						cancel()
					}
				case "direct reclaim":
					current.DirectScans++
				case "unexpected balloon":
					current.MemoryMiB++
				case "late allocation":
					if reads == 3 {
						current.AvailableMiB -= 32
					}
				case "canceled":
					cancel()
					return pressure.Sample{}, ctx.Err()
				case "lost telemetry", "rollback failure":
					return pressure.Sample{}, fault
				}
				return current, nil
			}
			err := reclaimActive(ctx, base, current, 480, 640, observe, set)
			if (err == nil) != (tc.name == "success") || !slices.Equal(writes, tc.want) {
				t.Fatalf("writes %v error %v", writes, err)
			}
			if tc.name == "rollback failure" && (!errors.Is(err, rollback) || !errors.Is(err, fault)) {
				t.Fatal(err)
			}
			if tc.name == "success" && reads != 3 {
				t.Fatal("missing settling check", reads)
			}
		})
	}
}

// A failed reservation must not unlock somebody else's operation. If the
// worker disappears after reserving, release even when no sample was read.
func TestAdjustmentReservationFailure(t *testing.T) {
	for _, tc := range []struct {
		name             string
		reserve, release int
		wantReleases     int32
	}{
		{"busy", 409, 204, 0},
		{"lost activity", 204, 204, 1},
		{"lost activity and release", 204, 503, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, m := testMachine()
			r.worker = workerclient.New("test", time.Second)
			var releases atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch {
				case strings.HasPrefix(req.URL.Path, "/maintenance/adjust/"):
					w.WriteHeader(tc.reserve)
				case req.URL.Path == "/status":
					if tc.reserve != 204 {
						t.Error("sampled without a hold")
					}
					w.WriteHeader(503)
				case strings.HasPrefix(req.URL.Path, "/maintenance/release/"):
					releases.Add(1)
					w.WriteHeader(tc.release)
				default:
					t.Errorf("unexpected worker request %s", req.URL.Path)
					w.WriteHeader(404)
				}
			}))
			defer srv.Close()
			m.instance.URL = srv.URL
			err := r.adjustActive(t.Context(), m, nil, pressure.Policy{}, pressure.Sample{}, pressure.Decision{Action: pressure.ReduceMemory})
			if err == nil || releases.Load() != tc.wantReleases || strings.Contains(err.Error(), "release not confirmed") != (tc.release != 204) {
				t.Fatalf("releases %d, error %v", releases.Load(), err)
			}
		})
	}
}
