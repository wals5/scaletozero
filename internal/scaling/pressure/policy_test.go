package pressure

import (
	"testing"
	"time"
)

// Fixed sampling times make both sides of each window testable without a timer.
func testPolicy() Policy {
	return Policy{Min: Size{1, 256}, Max: Size{4, 4096}, Interval: time.Second,
		DownAfter: 4 * time.Second, Cooldown: 5 * time.Second}
}

func sample() Sample {
	return Sample{Size: Size{2, 512}, At: time.Unix(100, 0), Active: 1, Admissions: 7,
		TotalTicks: 1000, BusyTicks: 200, AvailableMiB: 320, FreeMiB: 240, DirectScans: 5, OOMKills: 1}
}

func advance(s *Sample, busy uint64) {
	s.At = s.At.Add(time.Second)
	s.TotalTicks += 100
	s.BusyTicks += busy
}

func expect(t *testing.T, h *History, s Sample, cpu int, action string, target Size) {
	t.Helper()
	want := Decision{CPUPercent: cpu, Action: action, Target: target}
	if got := h.Observe(testPolicy(), s); got != want {
		t.Fatalf("at %v: got %+v, want %+v", s.At, got, want)
	}
}

func TestPolicyBounds(t *testing.T) {
	p := testPolicy()
	for _, period := range []time.Duration{100 * time.Millisecond, time.Minute} {
		p.Interval, p.DownAfter, p.Cooldown = period, 4*period, 2*period
		if err := p.Validate(); err != nil {
			t.Fatal(err)
		}
	}
	for _, change := range []func(*Policy){
		func(p *Policy) { p.Min.CPUs = 0 }, func(p *Policy) { p.Min.MemoryMiB = 255 },
		func(p *Policy) { p.Max.CPUs = 0 }, func(p *Policy) { p.Min.MemoryMiB = p.Max.MemoryMiB + 1 },
		func(p *Policy) { p.Min = p.Max }, func(p *Policy) { p.Interval = 100*time.Millisecond - 1 },
		func(p *Policy) { p.Interval = time.Minute + 1 }, func(p *Policy) { p.DownAfter-- }, func(p *Policy) { p.Cooldown-- },
	} {
		bad := p
		change(&bad)
		if bad.Validate() == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
}

func TestInvalidSampleClearsEvidence(t *testing.T) {
	for _, change := range []func(*Sample){
		func(s *Sample) { s.At = time.Time{} }, func(s *Sample) { s.Active = 0 }, func(s *Sample) { s.Admissions = 0 },
		func(s *Sample) { s.CPUs = 0 }, func(s *Sample) { s.CPUs = 5 }, func(s *Sample) { s.MemoryMiB = 255 }, func(s *Sample) { s.MemoryMiB = 4097 },
		func(s *Sample) { s.BusyTicks = s.TotalTicks + 1 }, func(s *Sample) { s.TotalTicks = 0; s.BusyTicks = 0 },
		func(s *Sample) { s.AvailableMiB = -1 }, func(s *Sample) { s.AvailableMiB = s.MemoryMiB + 1 },
		func(s *Sample) { s.FreeMiB = -1 }, func(s *Sample) { s.FreeMiB = s.MemoryMiB + 1 },
	} {
		var h History
		s := sample()
		h.Observe(testPolicy(), s)
		advance(&s, 90)
		bad := s
		change(&bad)
		if bad.Valid(testPolicy().Max) {
			t.Fatalf("accepted %+v", bad)
		}
		expect(t, &h, bad, -1, "", bad.Size)
		advance(&s, 90)
		expect(t, &h, s, -1, "", s.Size)
	}
}

func TestDiscontinuityRestartsWindow(t *testing.T) {
	for reason, change := range map[string]func(*Sample){
		"same active new admission": func(s *Sample) { s.Admissions++ },
		"changed concurrency":       func(s *Sample) { s.Active++ },
		"cpu hotplug":               func(s *Sample) { s.CPUs++ },
		"balloon change":            func(s *Sample) { s.MemoryMiB -= 32 },
		"same time":                 func(s *Sample) { s.At = s.At.Add(-time.Second) },
		"clock reversed":            func(s *Sample) { s.At = s.At.Add(-2 * time.Second) },
		"long gap":                  func(s *Sample) { s.At = s.At.Add(3 * time.Second) },
		"frozen total":              func(s *Sample) { s.TotalTicks -= 100 },
		"counter reset":             func(s *Sample) { s.BusyTicks = 0 },
		"impossible delta":          func(s *Sample) { s.BusyTicks += 51 },
		"scan reset":                func(s *Sample) { s.DirectScans = 0 },
		"oom reset":                 func(s *Sample) { s.OOMKills = 0 },
	} {
		t.Run(reason, func(t *testing.T) {
			var h History
			s := sample()
			expect(t, &h, s, -1, "", s.Size)
			// Break continuity on the very sample that would reclaim RAM.
			for range 4 {
				advance(&s, 50)
				expect(t, &h, s, 50, "", s.Size)
			}
			advance(&s, 50)
			change(&s)
			if !s.Valid(testPolicy().Max) {
				t.Fatal("expected individually valid sample")
			}
			expect(t, &h, s, -1, "", s.Size)
			for range 4 {
				advance(&s, 50)
				expect(t, &h, s, 50, "", s.Size)
			}
			advance(&s, 50)
			expect(t, &h, s, 50, ReduceMemory, Size{s.CPUs, s.MemoryMiB - 32})
		})
	}
}

func TestCPUHysteresisAndCooldown(t *testing.T) {
	var h History
	s := sample()
	expect(t, &h, s, -1, "", s.Size)
	for _, busy := range []uint64{80, 95, 79, 100, 80} {
		advance(&s, busy)
		expect(t, &h, s, int(busy), "", s.Size)
	}
	advance(&s, 80)
	expect(t, &h, s, 80, GrowCPU, Size{3, 512})
	s.CPUs = 3
	h.Changed(s.At, testPolicy())
	h.Reset() // a gap must not erase the cooldown
	advance(&s, 90)
	expect(t, &h, s, -1, "", s.Size)
	for range 5 {
		advance(&s, 90)
		expect(t, &h, s, 90, "", s.Size)
	}
	advance(&s, 90)
	expect(t, &h, s, 90, GrowCPU, Size{4, 512})
	s.CPUs = 4
	h.Changed(s.At, testPolicy())
	for range 8 {
		advance(&s, 100)
		if got := h.Observe(testPolicy(), s); got.Action != "" {
			t.Fatalf("exceeded ceiling: %+v", got)
		}
	}
}

func TestCPUReductionNeedsFreshLowWindow(t *testing.T) {
	var h History
	s := sample()
	s.MemoryMiB, s.AvailableMiB, s.FreeMiB = 256, 200, 160
	expect(t, &h, s, -1, "", s.Size)
	for _, busy := range []uint64{30, 0, 30, 15, 31, 30, 25, 0, 10} {
		advance(&s, busy)
		expect(t, &h, s, int(busy), "", s.Size)
	}
	advance(&s, 30)
	expect(t, &h, s, 30, ReduceCPU, Size{1, 256})
	s.CPUs = 1
	h.Changed(s.At, testPolicy())
	for range 12 {
		advance(&s, 0)
		if got := h.Observe(testPolicy(), s); got.Action != "" {
			t.Fatalf("below minimum: %+v", got)
		}
	}
}

func TestMemoryGrowthBypassesCooldown(t *testing.T) {
	for reason, change := range map[string]func(*Sample){
		"critical":             func(s *Sample) { s.AvailableMiB = 96 },
		"oom event":            func(s *Sample) { s.OOMKills++ },
		"direct reclaim":       func(s *Sample) { s.DirectScans++ },
		"unexpected deflation": func(s *Sample) { s.MemoryMiB++ },
	} {
		t.Run(reason, func(t *testing.T) {
			var h History
			s := sample()
			h.Changed(s.At, testPolicy())
			expect(t, &h, s, -1, "", s.Size)
			advance(&s, 80)
			change(&s)
			got := h.Observe(testPolicy(), s)
			if got.Action != GrowMemory || got.Target != (Size{2, 4096}) {
				t.Fatalf("missed pressure: %+v", got)
			}
		})
	}
	var h History
	s := sample()
	// One low sample is transient. Two consecutive lows call for growth.
	s.AvailableMiB = 140
	expect(t, &h, s, -1, "", s.Size)
	for _, avail := range []int64{128, 129, 128} {
		advance(&s, 50)
		s.AvailableMiB = avail
		expect(t, &h, s, 50, "", s.Size)
	}
	advance(&s, 50)
	expect(t, &h, s, 50, GrowMemory, Size{2, 4096})
	h.Failed(s.At, testPolicy(), s, GrowMemory)
	h.Reset()
	s.AvailableMiB = 0
	advance(&s, 50)
	expect(t, &h, s, -1, "", s.Size)
	advance(&s, 50)
	expect(t, &h, s, 50, GrowMemory, Size{2, 4096})
}

func TestMemoryStepSize(t *testing.T) {
	for _, step := range [][2]int64{{270, 256}, {512, 480}, {1024, 960}, {4096, 3968}} {
		var h History
		s := sample()
		s.MemoryMiB = step[0]
		s.AvailableMiB, s.FreeMiB = step[0]*3/4, step[0]*2/3
		expect(t, &h, s, -1, "", s.Size)
		for range 4 {
			advance(&s, 69)
			expect(t, &h, s, 69, "", s.Size)
		}
		advance(&s, 69)
		expect(t, &h, s, 69, ReduceMemory, Size{s.CPUs, step[1]})
	}
}

func TestMemoryReclaimVetoes(t *testing.T) {
	for reason, change := range map[string]func(*Sample){
		"busy":       func(s *Sample) { s.BusyTicks += 20 },
		"free pages": func(s *Sample) { s.FreeMiB = 127 },
		"available":  func(s *Sample) { s.AvailableMiB = 223 },
	} {
		t.Run(reason, func(t *testing.T) {
			var h History
			s := sample()
			// Start just above the reserve so crossing it is a veto
			// without also triggering rapid-allocation relief.
			s.AvailableMiB = 240
			expect(t, &h, s, -1, "", s.Size)
			for range 4 {
				advance(&s, 50)
				expect(t, &h, s, 50, "", s.Size)
			}
			advance(&s, 50)
			change(&s)
			if got := h.Observe(testPolicy(), s); got.Action != "" {
				t.Fatalf("unsafe reduction: %+v", got)
			}
			s.AvailableMiB, s.FreeMiB = 320, 240
			for range 4 {
				advance(&s, 50)
				expect(t, &h, s, 50, "", s.Size)
			}
			advance(&s, 50)
			expect(t, &h, s, 50, ReduceMemory, Size{2, 480})
		})
	}
}

func TestMemoryUsageTrend(t *testing.T) {
	var h History
	s := sample()
	expect(t, &h, s, -1, "", s.Size)
	// A sequence of small drops can exceed the 8 MiB allowance cumulatively.
	// Crossing the limit starts a fresh window at the new baseline.
	for _, avail := range []int64{320, 318, 316, 312, 311, 311, 311, 311} {
		advance(&s, 50)
		s.AvailableMiB = avail
		expect(t, &h, s, 50, "", s.Size)
	}
	advance(&s, 50)
	expect(t, &h, s, 50, ReduceMemory, Size{2, 480})
}

func TestSafeReclaimAtEveryStep(t *testing.T) {
	base := sample()
	for _, delta := range []int64{0, 16, 32} {
		s := base
		advance(&s, 50)
		s.MemoryMiB -= delta
		s.AvailableMiB -= delta + 8
		s.FreeMiB -= delta
		if !SafeReclaim(base, s, 480) {
			t.Fatalf("safe step rejected: %+v", s)
		}
		for _, change := range []func(*Sample){
			func(s *Sample) { s.Active-- }, func(s *Sample) { s.Admissions++ }, func(s *Sample) { s.CPUs++ },
			func(s *Sample) { s.DirectScans++ }, func(s *Sample) { s.OOMKills++ },
			func(s *Sample) { s.MemoryMiB = 513 }, func(s *Sample) { s.MemoryMiB = 479 },
			func(s *Sample) { s.AvailableMiB-- }, func(s *Sample) { s.FreeMiB = 127 - delta },
		} {
			bad := s
			change(&bad)
			if SafeReclaim(base, bad, 480) {
				t.Fatalf("unsafe step accepted: %+v", bad)
			}
		}
	}
}

func TestReserveAbsoluteAndFractionalFloors(t *testing.T) {
	for _, tc := range []struct{ target, available, free int64 }{{256, 160, 96}, {512, 205, 103}} {
		s := sample()
		s.MemoryMiB = tc.target + 32
		s.AvailableMiB, s.FreeMiB = tc.available+32, tc.free+32
		if !HasReserve(s, tc.target) {
			t.Fatal("rejected exact reserve", tc)
		}
		s.FreeMiB--
		if HasReserve(s, tc.target) {
			t.Fatal("free reserve", tc)
		}
		s.FreeMiB++
		s.AvailableMiB--
		if HasReserve(s, tc.target) {
			t.Fatal("available reserve", tc)
		}
	}
}

func TestPressureAfterAdjustment(t *testing.T) {
	p := testPolicy()
	for _, tc := range []struct {
		name   string
		mutate func(*Sample)
	}{
		{"oom between samples", func(s *Sample) { s.OOMKills++ }},
		{"direct scan", func(s *Sample) { s.DirectScans++ }},
		{"balloon deflated", func(s *Sample) { s.MemoryMiB++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var h History
			s := sample()
			target := Size{2, 480}
			h.Applied(s.At, p, s, target)
			s.Size = target
			advance(&s, 30)
			tc.mutate(&s)
			expect(t, &h, s, -1, GrowMemory, Size{2, 4096})
		})
	}
	var h History
	s := sample()
	h.Observe(p, s)
	advance(&s, 30)
	s.AvailableMiB -= 100
	expect(t, &h, s, 30, GrowMemory, Size{2, 4096})
}

func TestHotplugTransientDoesNotReverseImmediately(t *testing.T) {
	s := sample()
	var h History
	h.Applied(s.At, testPolicy(), s, s.Size)
	for i := 0; i < 6; i++ {
		advance(&s, 100)
		if d := h.Observe(testPolicy(), s); d.Action != "" {
			t.Fatal(i, d)
		}
	}
	advance(&s, 20)
	expect(t, &h, s, 20, "", s.Size)
}

func TestRapidAllocationImmediatelyAfterResize(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Sample)
		want   string
	}{
		{"balloon alone", func(s *Sample) {}, ""},
		{"rapid allocation", func(s *Sample) { s.AvailableMiB -= 80 }, GrowMemory},
		{"other job", func(s *Sample) { s.AvailableMiB -= 80; s.Admissions++ }, ""},
		{"stale", func(s *Sample) { s.AvailableMiB -= 80; s.At = s.At.Add(4 * time.Second) }, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := sample()
			var h History
			target := Size{2, 480}
			h.Applied(s.At, testPolicy(), s, target)
			s.Size = target
			s.AvailableMiB -= 32
			advance(&s, 10)
			tc.change(&s)
			d := h.Observe(testPolicy(), s)
			if d.Action != tc.want || d.CPUPercent != -1 {
				t.Fatal(d)
			}
		})
	}
}

func TestFailedAdjustmentDoesNotDelayEmergencyGrowth(t *testing.T) {
	for _, action := range []string{GrowCPU, ReduceCPU, ReduceMemory} {
		t.Run(action, func(t *testing.T) {
			for _, trigger := range []func(*Sample){
				func(s *Sample) { s.AvailableMiB, s.FreeMiB = 32, 12 },
				func(s *Sample) { s.DirectScans++ },
				func(s *Sample) { s.OOMKills++ },
				func(s *Sample) { s.AvailableMiB -= 100 },
			} {
				var h History
				s := sample()
				h.Failed(s.At, testPolicy(), s, action)
				advance(&s, 95)
				trigger(&s)
				expect(t, &h, s, -1, GrowMemory, Size{2, 4096})
			}
		})
	}
}

func TestRapidAllocationAfterLostCPUReply(t *testing.T) {
	var h History
	s := sample()
	h.Failed(s.At, testPolicy(), s, GrowCPU)
	advance(&s, 95)
	s.CPUs++ // The hotplug succeeded but the guest reply was lost.
	s.AvailableMiB -= 100
	expect(t, &h, s, -1, GrowMemory, Size{3, 4096})
}
