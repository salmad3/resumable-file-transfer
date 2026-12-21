package main

import (
	"crypto/sha256"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func TestClassifyAccept(t *testing.T) {
	for _, tc := range []struct {
		want   acceptAction
		errors []error
	}{
		{acceptRetry, []error{syscall.ECONNABORTED, syscall.ECONNRESET, syscall.EINTR}},
		{acceptBackoff, []error{
			syscall.EMFILE, syscall.ENFILE, syscall.ENOBUFS, syscall.ENOMEM,
			syscall.ENETDOWN, syscall.ENETUNREACH, syscall.EHOSTDOWN, syscall.EHOSTUNREACH,
			syscall.EPROTO, syscall.ENOPROTOOPT, syscall.EOPNOTSUPP,
		}},
		{acceptFatal, []error{syscall.EBADF, syscall.EINVAL, syscall.ENOTSOCK, net.ErrClosed}},
	} {
		for _, err := range tc.errors {
			wrapped := &net.OpError{Op: "accept", Net: "tcp", Err: os.NewSyscallError("accept", err)}
			if got := classifyAccept(wrapped); got != tc.want {
				t.Errorf("%v returned %d, want %d", wrapped, got, tc.want)
			}
		}
	}
}

func TestManifestRotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "accounts")
	previous, current := strings.Repeat("1", 64), strings.Repeat("b", 64)
	oldHash, newHash := sha256.Sum256([]byte(previous)), sha256.Sum256([]byte(current))
	data := fmt.Sprintf("%x north editor\n%x north editor\n", oldHash, newHash)
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	accounts, n, err := loadManifest(path)
	if err != nil || n != 1 {
		t.Fatalf("load: %v, tenants=%d", err, n)
	}
	a, first := authenticate(accounts, []byte(previous))
	b, second := authenticate(accounts, []byte(current))
	if !first || !second || a != b || a.principal != "editor" {
		t.Fatal("principal changed during key rotation")
	}
	if _, ok := authenticate(accounts, []byte(strings.ToUpper(current))); ok {
		t.Fatal("accepted uppercase secret")
	}
}

func TestCanonicalNumbers(t *testing.T) {
	for _, s := range []string{"", "00", "+1", "-1", " 1", "1_", "65", "18446744073709551616"} {
		if _, ok := decimal(s, 64); ok {
			t.Fatalf("accepted %q", s)
		}
	}
	if n, ok := decimal("64", 64); !ok || n != 64 {
		t.Fatal("inclusive maximum")
	}
}

func TestAdmissionCountsQueuedWork(t *testing.T) {
	const tenantLimit = workers / 4
	d := dispatcher{tenantLimit: tenantLimit, jobs: make(chan *request, tenantLimit+1), active: make([]int, 2)}
	for range tenantLimit {
		if !d.admit(&request{tenant: 0}) {
			t.Fatal("rejected under quota")
		}
	}
	if d.admit(&request{tenant: 0}) || !d.admit(&request{tenant: 1}) {
		t.Fatal("incorrect per-tenant admission")
	}
	if d.admit(&request{tenant: 1}) || d.active[1] != 1 {
		t.Fatal("rejected work consumed a permit")
	}
}

func TestDatabaseMarkerCannotFallBack(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("PGHOST", "")
	if err := os.Mkdir("@postgres", 0700); err != nil {
		t.Fatal(err)
	}
	if backend, err := openBackend("@postgres", 1, 4); err == nil {
		backend.close()
		t.Fatal("opened local storage for the cluster marker")
	}
}
