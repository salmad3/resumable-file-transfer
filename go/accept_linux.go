package main

import "syscall"

func isNoNetwork(code syscall.Errno) bool { return code == syscall.ENONET }
