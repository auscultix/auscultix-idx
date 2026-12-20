//go:build !windows && !linux && !darwin

package sysstat

func read() Raw { return Raw{} }
