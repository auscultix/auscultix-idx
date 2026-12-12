package sysstat

import (
	"testing"
	"time"
)

func TestReadings(t *testing.T) {
	a := Read()
	if !a.OK {
		t.Skip("no counters on this system")
	}
	end := time.Now().Add(300 * time.Millisecond)
	x := 0
	for time.Now().Before(end) { // keep one core busy
		x++
	}
	b := Read()
	s := Between(a, b)
	t.Logf("proc %.1f%% sys %.1f%% procmem %d MB sysmem %d/%d MB (%.0f%%) heap %d KB", s.ProcCPU, s.SysCPU, s.ProcMem>>20, s.SysMemUsed>>20, s.SysMemAll>>20, s.SysMemPct, s.Heap>>10)
	if s.ProcCPU <= 0 || s.ProcCPU > 100 || s.SysCPU <= 0 || s.SysCPU > 100 {
		t.Fatalf("cpu %v %v", s.ProcCPU, s.SysCPU)
	}
	if s.ProcMem == 0 || s.SysMemAll == 0 || s.SysMemUsed > s.SysMemAll || s.ProcMem > s.SysMemAll {
		t.Fatalf("memory %+v", s)
	}
	_ = x
}
