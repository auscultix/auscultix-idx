//go:build windows

package sysstat

import (
	"syscall"
	"time"
	"unsafe"
)

var (
	kernel32              = syscall.NewLazyDLL("kernel32.dll")
	procGetSystemTimes    = kernel32.NewProc("GetSystemTimes")
	procGlobalMemStatusEx = kernel32.NewProc("GlobalMemoryStatusEx")
	procK32GetProcMemInfo = kernel32.NewProc("K32GetProcessMemoryInfo")
)

func ft(f syscall.Filetime) time.Duration {
	return time.Duration((uint64(f.HighDateTime)<<32 | uint64(f.LowDateTime)) * 100)
}

type memoryStatusEx struct {
	Length               uint32
	MemoryLoad           uint32
	TotalPhys            uint64
	AvailPhys            uint64
	TotalPageFile        uint64
	AvailPageFile        uint64
	TotalVirtual         uint64
	AvailVirtual         uint64
	AvailExtendedVirtual uint64
}

type processMemoryCounters struct {
	CB                         uint32
	PageFaultCount             uint32
	PeakWorkingSetSize         uintptr
	WorkingSetSize             uintptr
	QuotaPeakPagedPoolUsage    uintptr
	QuotaPagedPoolUsage        uintptr
	QuotaPeakNonPagedPoolUsage uintptr
	QuotaNonPagedPoolUsage     uintptr
	PagefileUsage              uintptr
	PeakPagefileUsage          uintptr
}

func read() Raw {
	var r Raw
	h, err := syscall.GetCurrentProcess()
	if err != nil {
		return r
	}
	var c, e, k, u syscall.Filetime
	if syscall.GetProcessTimes(h, &c, &e, &k, &u) == nil {
		r.ProcCPU = ft(k) + ft(u)
		r.OK = true
	}
	var idle, kern, user syscall.Filetime
	if ok, _, _ := procGetSystemTimes.Call(uintptr(unsafe.Pointer(&idle)), uintptr(unsafe.Pointer(&kern)), uintptr(unsafe.Pointer(&user))); ok != 0 {
		// kernel time includes idle time
		r.SysTotal = ft(kern) + ft(user)
		r.SysBusy = r.SysTotal - ft(idle)
	}
	ms := memoryStatusEx{Length: uint32(unsafe.Sizeof(memoryStatusEx{}))}
	if ok, _, _ := procGlobalMemStatusEx.Call(uintptr(unsafe.Pointer(&ms))); ok != 0 {
		r.SysMemAll, r.SysMemUsed = ms.TotalPhys, ms.TotalPhys-ms.AvailPhys
	}
	pm := processMemoryCounters{CB: uint32(unsafe.Sizeof(processMemoryCounters{}))}
	if ok, _, _ := procK32GetProcMemInfo.Call(uintptr(h), uintptr(unsafe.Pointer(&pm)), uintptr(pm.CB)); ok != 0 {
		r.ProcMem = uint64(pm.WorkingSetSize)
	}
	return r
}
