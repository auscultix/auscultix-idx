// Package sysstat reads CPU and memory use of this process and of the machine, without
// cgo: Windows system calls, /proc on Linux. Where nothing is available the values are 0
// and OK is false.
package sysstat

import (
	"runtime"
	"time"
)

// Raw is one reading of the counters (times are cumulative).
type Raw struct {
	At         time.Time
	ProcCPU    time.Duration // CPU time used by this process (user + kernel)
	SysBusy    time.Duration // CPU time the machine spent busy, all cores
	SysTotal   time.Duration // all CPU time of the machine, all cores
	ProcMem    uint64        // this process's resident memory (working set), bytes
	SysMemUsed uint64
	SysMemAll  uint64
	OK         bool
}

// Sample is what changed between two readings.
type Sample struct {
	ProcCPU    float64 // percent of the whole machine (all cores = 100)
	SysCPU     float64 // percent busy, whole machine
	ProcMem    uint64
	SysMemUsed uint64
	SysMemAll  uint64
	SysMemPct  float64
	Heap       uint64 // Go heap in use
	Goroutines int
}

// Read takes a reading now.
func Read() Raw {
	r := read()
	r.At = time.Now()
	return r
}

// Between computes the sample from two readings (a before b).
func Between(a, b Raw) Sample {
	var s Sample
	wall := b.At.Sub(a.At)
	if wall > 0 && b.ProcCPU >= a.ProcCPU {
		s.ProcCPU = clampPct(100 * float64(b.ProcCPU-a.ProcCPU) / float64(wall) / float64(runtime.NumCPU()))
	}
	if tot := b.SysTotal - a.SysTotal; tot > 0 && b.SysBusy >= a.SysBusy {
		s.SysCPU = clampPct(100 * float64(b.SysBusy-a.SysBusy) / float64(tot))
	}
	s.ProcMem, s.SysMemUsed, s.SysMemAll = b.ProcMem, b.SysMemUsed, b.SysMemAll
	if b.SysMemAll > 0 {
		s.SysMemPct = clampPct(100 * float64(b.SysMemUsed) / float64(b.SysMemAll))
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	s.Heap = ms.HeapInuse
	s.Goroutines = runtime.NumGoroutine()
	return s
}

func clampPct(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 100 {
		return 100
	}
	return v
}
