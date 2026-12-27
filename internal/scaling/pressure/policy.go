// Package pressure decides one bounded capacity change from Linux guest
// counters. It has no engine, hypervisor, clock or transport dependencies.
package pressure

import (
	"errors"
	"time"
)

type Size struct {
	CPUs      int   `json:"cpus"`
	MemoryMiB int64 `json:"memory_mib"`
}

type Policy struct {
	Min, Max                      Size
	Interval, DownAfter, Cooldown time.Duration
}

func (p Policy) Validate() error {
	if p.Min.CPUs < 1 || p.Min.CPUs > p.Max.CPUs || p.Min.MemoryMiB < 256 || p.Min.MemoryMiB > p.Max.MemoryMiB || p.Min == p.Max {
		return errors.New("active VM minimum must fit the ceiling, use at least 1 CPU and 256 MiB, and permit resizing")
	}
	if p.Interval < 100*time.Millisecond || p.Interval > time.Minute || p.DownAfter < 4*p.Interval || p.Cooldown < 2*p.Interval {
		return errors.New("VM sampling requires 100ms..1m, a reduction window of at least four intervals and a cooldown of at least two")
	}
	return nil
}

type Sample struct {
	Size
	At                    time.Time
	Active                int
	Admissions            uint64
	BusyTicks, TotalTicks uint64
	AvailableMiB, FreeMiB int64
	DirectScans, OOMKills uint64
}

func (s Sample) Valid(maximum Size) bool {
	return !s.At.IsZero() && s.Active > 0 && s.Admissions >= uint64(s.Active) &&
		s.CPUs > 0 && s.CPUs <= maximum.CPUs && s.MemoryMiB >= 256 && s.MemoryMiB <= maximum.MemoryMiB &&
		s.TotalTicks > 0 && s.BusyTicks <= s.TotalTicks && s.AvailableMiB >= 0 && s.AvailableMiB <= s.MemoryMiB &&
		s.FreeMiB >= 0 && s.FreeMiB <= s.MemoryMiB
}

// Continuity is required even if one attempt finishes and a new one starts
// between polls with the same active count. CPU hotplug changes the denominator.
func (s Sample) follows(last Sample, interval time.Duration) bool {
	gap := s.At.Sub(last.At)
	return gap > 0 && gap <= 3*interval && s.Size == last.Size && s.Active == last.Active && s.Admissions == last.Admissions &&
		s.TotalTicks > last.TotalTicks && s.BusyTicks >= last.BusyTicks && s.BusyTicks-last.BusyTicks <= s.TotalTicks-last.TotalTicks &&
		s.DirectScans >= last.DirectScans && s.OOMKills >= last.OOMKills
}

const (
	GrowCPU      = "grow_cpu"
	GrowMemory   = "grow_memory"
	ReduceCPU    = "reduce_cpu"
	ReduceMemory = "reduce_memory"
)

type Decision struct {
	Target     Size
	Action     string
	CPUPercent int // -1 until two compatible samples have been observed
}

// History is owned by a single worker. Gaps discard evidence, never the
// cooldown. Each reduction requires a new uninterrupted low-pressure window.
type History struct {
	last                      Sample
	cpuLow, memLow            time.Time
	highCPU, lowMemory        int
	peakAvailable             int64
	quietUntil, retryGrowthAt time.Time
}

func (h *History) Reset() {
	*h = History{quietUntil: h.quietUntil, retryGrowthAt: h.retryGrowthAt}
}

func (h *History) Changed(now time.Time, p Policy) {
	h.Reset()
	h.quietUntil = now.Add(p.Cooldown)
}

// A failed hotplug or reclaim must not delay emergency RAM relief.
// Preserve reclaim counters but never take CPU deltas across an uncertain change.
func (h *History) Failed(now time.Time, p Policy, base Sample, action string) {
	h.Changed(now, p)
	h.last = base
	h.last.At, h.last.Active = now, 0
	if action == GrowMemory {
		h.retryGrowthAt = now.Add(2 * p.Interval)
	}
}

// Applied preserves emergency counters across the change, but deliberately
// leaves Active unset so CPU deltas cannot span a topology change.
func (h *History) Applied(now time.Time, p Policy, base Sample, target Size) {
	h.Changed(now, p)
	// A fast allocation immediately after a resize still needs relief. Account
	// for the expected change in available bytes from ballooning itself.
	h.last = Sample{At: now, Size: target, OOMKills: base.OOMKills, DirectScans: base.DirectScans,
		Admissions: base.Admissions, AvailableMiB: base.AvailableMiB + target.MemoryMiB - base.MemoryMiB}
}

// Keep a larger reserve during active work than during idle standby. Require
// actual free pages as well as MemAvailable, which includes reclaimable cache.
func HasReserve(s Sample, targetMiB int64) bool {
	delta := max(int64(0), s.MemoryMiB-targetMiB)
	return s.AvailableMiB-delta >= max(160, (targetMiB*2+4)/5) &&
		s.FreeMiB-delta >= max(96, (targetMiB+4)/5)
}

// SafeReclaim is also called on fresh, fenced samples immediately before and
// after each balloon increment. An observed increase in reclaim or OOM events
// vetoes the remaining steps even if free memory has already recovered.
func SafeReclaim(base, current Sample, targetMiB int64) bool {
	return current.Active == base.Active && current.Admissions == base.Admissions &&
		current.DirectScans == base.DirectScans && current.OOMKills == base.OOMKills &&
		current.CPUs == base.CPUs && current.MemoryMiB <= base.MemoryMiB && current.MemoryMiB >= targetMiB &&
		current.AvailableMiB+base.MemoryMiB-current.MemoryMiB+8 >= base.AvailableMiB && HasReserve(current, targetMiB)
}

func (h *History) Observe(p Policy, s Sample) Decision {
	d := Decision{Target: s.Size, CPUPercent: -1}
	last := h.last
	if !s.Valid(p.Max) {
		h.Reset()
		return d
	}
	continuous := s.follows(last, p.Interval)
	if !continuous {
		h.Reset()
	}
	h.last = s
	if continuous {
		d.CPUPercent = int(100 * float64(s.BusyTicks-last.BusyTicks) / float64(s.TotalTicks-last.TotalTicks))
	}
	// A spontaneous balloon deflation, direct reclaim or a low absolute
	// reserve warrants immediate relief, even just after a reduction.
	// Even before the low watermark, restore if the most recent
	// allocation rate would exhaust usable memory within two more polls.
	drop := last.AvailableMiB - s.AvailableMiB
	// A lost CPU hotplug reply invalidates CPU deltas, not a RAM trend.
	afterResize := last.Active == 0 && last.Admissions == s.Admissions && last.MemoryMiB == s.MemoryMiB &&
		s.At.After(last.At) && s.At.Sub(last.At) <= 3*p.Interval
	urgent := s.AvailableMiB <= max(96, s.MemoryMiB/6) ||
		((continuous || afterResize) && drop >= 32 && s.AvailableMiB <= 2*drop+96) ||
		(!last.At.IsZero() && (s.OOMKills > last.OOMKills || s.DirectScans > last.DirectScans || s.MemoryMiB > last.MemoryMiB))
	if urgent || s.AvailableMiB <= max(128, s.MemoryMiB/4) {
		h.lowMemory++
	} else {
		h.lowMemory = 0
	}
	if s.MemoryMiB < p.Min.MemoryMiB || (s.MemoryMiB < p.Max.MemoryMiB && (urgent || h.lowMemory >= 2)) {
		if s.At.Before(h.retryGrowthAt) {
			return d
		}
		d.Target.MemoryMiB = p.Max.MemoryMiB
		d.Action = GrowMemory
		return d
	}
	if !continuous {
		return d
	}
	// Discard hotplug and settling transients instead of accumulating
	// votes during the cooldown and acting on its very first tick.
	if s.At.Before(h.quietUntil) {
		return d
	}
	if d.CPUPercent >= 80 {
		h.highCPU++
	} else {
		h.highCPU = 0
	}
	if s.CPUs < p.Min.CPUs || (s.CPUs < p.Max.CPUs && h.highCPU >= 3) {
		d.Target.CPUs = max(p.Min.CPUs, s.CPUs+1)
		d.Action = GrowCPU
		return d
	}
	if h.lowMemory > 0 || urgent {
		h.cpuLow, h.memLow = time.Time{}, time.Time{}
		return d
	}
	if d.CPUPercent <= 30 && s.CPUs > p.Min.CPUs {
		if h.cpuLow.IsZero() {
			h.cpuLow = s.At
		}
		if s.At.Sub(h.cpuLow) >= p.DownAfter {
			d.Target.CPUs--
			d.Action = ReduceCPU
			return d
		}
	} else {
		h.cpuLow = time.Time{}
	}
	// Bound one reduction to ~1/16 of current memory, with a 32 MiB
	// minimum step for small guests and an absolute 128 MiB cap.
	next := max(p.Min.MemoryMiB, s.MemoryMiB-min(128, max(32, s.MemoryMiB/16)))
	if d.CPUPercent >= 70 || next >= s.MemoryMiB || !HasReserve(s, next) {
		h.memLow = time.Time{}
	} else {
		if h.memLow.IsZero() || s.AvailableMiB+8 < h.peakAvailable {
			h.memLow = s.At
			h.peakAvailable = s.AvailableMiB
		}
		h.peakAvailable = max(h.peakAvailable, s.AvailableMiB)
		if s.At.Sub(h.memLow) >= p.DownAfter {
			d.Target.MemoryMiB = next
			d.Action = ReduceMemory
		}
	}
	return d
}
