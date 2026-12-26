package vmruntime

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/scaling/pressure"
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
