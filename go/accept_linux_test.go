package main

import (
	"syscall"
	"testing"
)

func TestAcceptNoNetwork(t *testing.T) {
	if classifyAccept(syscall.ENONET) != acceptBackoff {
		t.Fatal("ENONET should delay the next accept")
	}
}
