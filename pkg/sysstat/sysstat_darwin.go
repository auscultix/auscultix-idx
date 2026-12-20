//go:build darwin

package sysstat

import (
	"syscall"
	"time"
	"unsafe"
)

// procTaskInfo mirrors struct proc_taskinfo from <sys/proc_info.h>. The kernel
// fills the whole 96-byte struct for PROC_PIDTASKINFO; only the first four
// fields are read, the rest are kept so the size is exact.
type procTaskInfo struct {
	VirtualSize   uint64 // pti_virtual_size
	ResidentSize  uint64 // pti_resident_size (bytes)
	TotalUser     uint64 // pti_total_user (nanoseconds)
	TotalSystem   uint64 // pti_total_system (nanoseconds)
	ThreadsUser   uint64
	ThreadsSystem uint64
	Policy        int32
	Faults        int32
	Pageins       int32
	CowFaults     int32
	MessagesSent  int32
	MessagesRecvd int32
	SyscallsMach  int32
	SyscallsUnix  int32
	Csw           int32
	Threadnum     int32
	Numrunning    int32
	Priority      int32
}

const (
	procInfoCallPidInfo = 2  // PROC_INFO_CALL_PIDINFO
	procPidTaskInfo     = 4  // PROC_PIDTASKINFO
	ctlHW               = 6  // CTL_HW
	hwMemsize           = 24 // HW_MEMSIZE
)

// read gathers what macOS exposes without cgo. Process CPU time and resident
// memory come from the proc_info system call, and total physical memory from
// the hw.memsize sysctl. Machine-wide CPU busy time and used memory need the
// Mach host_statistics interface, which is unavailable without cgo, so SysBusy,
// SysTotal and SysMemUsed stay 0; Between then reports those as 0 (see the
// package note). OK is true once the process reading succeeds.
func read() Raw {
	var r Raw

	var ti procTaskInfo
	n, _, errno := syscall.Syscall6(
		uintptr(syscall.SYS_PROC_INFO),
		procInfoCallPidInfo,
		uintptr(syscall.Getpid()),
		procPidTaskInfo,
		0, // arg
		uintptr(unsafe.Pointer(&ti)),
		unsafe.Sizeof(ti),
	)
	if errno == 0 && n >= unsafe.Sizeof(ti) {
		r.ProcCPU = time.Duration(ti.TotalUser + ti.TotalSystem) // nanoseconds
		r.ProcMem = ti.ResidentSize
		r.OK = true
	}

	mib := [2]int32{ctlHW, hwMemsize}
	var mem uint64
	sz := unsafe.Sizeof(mem)
	_, _, errno = syscall.Syscall6(
		uintptr(syscall.SYS___SYSCTL),
		uintptr(unsafe.Pointer(&mib[0])),
		uintptr(len(mib)),
		uintptr(unsafe.Pointer(&mem)),
		uintptr(unsafe.Pointer(&sz)),
		0, 0,
	)
	if errno == 0 && mem > 0 {
		r.SysMemAll = mem
	}

	return r
}
