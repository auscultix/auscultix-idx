//go:build !windows && !linux

package sysstat

func read() Raw { return Raw{} }
