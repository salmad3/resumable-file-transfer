package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestInterruptedPublishAndQuota(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	tenant := filepath.Join(root, "alpha")
	if err := os.Mkdir(tenant, 0700); err != nil {
		t.Fatal(err)
	}
	data := []byte("published")
	hash := fmt.Sprintf("%x", sha256.Sum256(data))
	blob := filepath.Join(tenant, hash+".blob")
	stage := filepath.Join(tenant, hash+".part")
	if err := os.WriteFile(blob, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(blob, stage); err != nil {
		t.Fatal(err)
	}
	s, err := newService(root, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	r := &request{tenantName: "alpha", deadline: time.Now().Add(time.Minute)}
	op := transfer{hash: hash, op: "GET", size: chunkLimit}
	if line := s.operate(r, &op); line != "OK DATA 9 9" || string(op.data) != "published" {
		t.Fatalf("recovered %q with %q", line, op.data)
	}
	if _, err := os.Lstat(stage); !os.IsNotExist(err) {
		t.Fatalf("staging link still present or inaccessible: %v", err)
	}
	if n := s.accounts[0].used; n != 1 {
		t.Fatalf("count = %d, want 1", n)
	}
	other := transfer{hash: fmt.Sprintf("%x", sha256.Sum256(nil)), op: "PUT"}
	if line := s.operate(r, &other); line != "ERR FULL" {
		t.Fatalf("quota check = %q", line)
	}
}
