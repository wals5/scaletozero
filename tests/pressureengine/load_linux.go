package main

import (
	"errors"
	"runtime"
	"sync"

	"golang.org/x/sys/unix"
)

type target struct {
	CPU       int  `json:"cpu"`
	MemoryMiB int  `json:"memory_mib"`
	Done      bool `json:"done"`
}

// A single /work request owns its load. Only the polling loop mutates it.
type load struct {
	workers int
	stop    chan struct{}
	wg      sync.WaitGroup
	blocks  [][]byte
}

func (l *load) apply(t target) error {
	if t.CPU < 0 || t.CPU > 64 || t.MemoryMiB < 0 || t.MemoryMiB > 4096 {
		return errors.New("invalid CPU or memory target")
	}
	// Map in MiB units so a resize touches only the difference. Dropping
	// mappings releases the pages immediately, independently of the Go GC.
	for len(l.blocks) > t.MemoryMiB {
		last := len(l.blocks) - 1
		if err := unix.Munmap(l.blocks[last]); err != nil {
			return err
		}
		l.blocks[last] = nil
		l.blocks = l.blocks[:last]
	}
	for len(l.blocks) < t.MemoryMiB {
		block, err := unix.Mmap(-1, 0, 1<<20, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_ANON|unix.MAP_PRIVATE)
		if err != nil {
			return err
		}
		for i := 0; i < len(block); i += unix.Getpagesize() {
			block[i] = 1
		}
		l.blocks = append(l.blocks, block)
	}
	if l.workers != t.CPU {
		l.stopCPU()
		if t.CPU > 0 {
			l.stop = make(chan struct{})
			var started sync.WaitGroup
			started.Add(t.CPU)
			l.wg.Add(t.CPU)
			for range t.CPU {
				go func() {
					defer l.wg.Done()
					started.Done()
					spin(l.stop)
				}()
			}
			started.Wait()
			l.workers = t.CPU
		}
	}
	return nil
}

func (l *load) stopCPU() {
	if l.stop != nil {
		close(l.stop)
		l.wg.Wait()
		l.stop = nil
		l.workers = 0
	}
}

func spin(stop <-chan struct{}) {
	for {
		for range 1 << 14 {
			select {
			case <-stop:
				return
			default:
			}
		}
		// Keep the management path responsive even on a one-vCPU guest.
		runtime.Gosched()
	}
}
