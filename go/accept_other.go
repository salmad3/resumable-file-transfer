//go:build !linux

package main

import "syscall"

func isNoNetwork(syscall.Errno) bool { return false }
