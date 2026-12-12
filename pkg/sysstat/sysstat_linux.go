//go:build linux

package sysstat

import (
	"os"
	"strconv"
	"strings"
	"time"
)

const clkTck = 100 // USER_HZ on Linux

func read() Raw {
	var r Raw
	if b, err := os.ReadFile("/proc/self/stat"); err == nil {
		s := string(b)
		if i := strings.LastIndexByte(s, ')'); i > 0 {
			f := strings.Fields(s[i+1:])
			if len(f) > 22 {
				ut, _ := strconv.ParseUint(f[11], 10, 64)
				st, _ := strconv.ParseUint(f[12], 10, 64)
				r.ProcCPU = time.Duration(ut+st) * time.Second / clkTck
				rss, _ := strconv.ParseUint(f[21], 10, 64)
				r.ProcMem = rss * uint64(os.Getpagesize())
				r.OK = true
			}
		}
	}
	if b, err := os.ReadFile("/proc/stat"); err == nil {
		line, _, _ := strings.Cut(string(b), "\n")
		f := strings.Fields(line)
		if len(f) > 4 && f[0] == "cpu" {
			var tot, idle uint64
			for i, x := range f[1:] {
				v, _ := strconv.ParseUint(x, 10, 64)
				tot += v
				if i == 3 || i == 4 { // idle, iowait
					idle += v
				}
			}
			r.SysTotal = time.Duration(tot) * time.Second / clkTck
			r.SysBusy = time.Duration(tot-idle) * time.Second / clkTck
		}
	}
	if b, err := os.ReadFile("/proc/meminfo"); err == nil {
		var total, avail uint64
		for _, l := range strings.Split(string(b), "\n") {
			f := strings.Fields(l)
			if len(f) < 2 {
				continue
			}
			v, _ := strconv.ParseUint(f[1], 10, 64)
			switch f[0] {
			case "MemTotal:":
				total = v * 1024
			case "MemAvailable:":
				avail = v * 1024
			}
		}
		if total > 0 && avail <= total {
			r.SysMemAll, r.SysMemUsed = total, total-avail
		}
	}
	return r
}
