//go:build postgres

package main

import (
	"strings"
	"testing"
)

func TestPostgresRequiresExplicitSocket(t *testing.T) {
	for name, value := range map[string]string{
		"PGHOST": "/run/postgresql", "PGPORT": "5432", "PGDATABASE": "app",
		"PGUSER": "worker", "PGHOSTADDR": "", "PGSERVICE": "",
	} {
		t.Setenv(name, value)
	}
	reject := func(t *testing.T, root string) {
		t.Helper()
		if backend, err := openBackend(root, 1, 4); err == nil {
			backend.close()
			t.Fatal("accepted invalid cluster configuration")
		}
	}
	reject(t, t.TempDir())
	for _, tc := range []struct{ key, value string }{
		{"PGHOST", ""}, {"PGHOST", "127.0.0.1"}, {"PGHOST", "/tmp,/run"},
		{"PGHOST", "/" + strings.Repeat("x", 108)}, {"PGHOSTADDR", "127.0.0.1"},
		{"PGPORT", ""}, {"PGPORT", "05432"}, {"PGPORT", "0"}, {"PGPORT", "65536"},
		{"PGUSER", ""}, {"PGUSER", strings.Repeat("x", 64)}, {"PGDATABASE", "a\nb"},
		{"PGDATABASE", ""}, {"PGSERVICE", "other"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			reject(t, "@postgres")
		})
	}
}

func TestPostgresReplyFraming(t *testing.T) {
	get := transfer{op: "GET", offset: 1, size: 3}
	put := transfer{op: "PUT", offset: 1, size: 3, total: 4}
	for _, tc := range []struct {
		op            transfer
		line, payload string
		valid         bool
	}{
		{get, "OK DATA 4 3", "\x00\n\xff", true},
		{get, "OK DATA 3 2", "ab", true},
		{get, "OK DATA 1 0", "", true},
		{get, "OK DATA 0 0", "", false},
		{get, "OK DATA 4 3", "ab", false},
		{get, "OK DATA 4 2", "ab", false},
		{get, "OK DATA 4 3\n", "abc", false},
		{get, "ERR OFFSET", "a", false},
		{put, "OK DONE 4", "", true},
		{put, "OK PART 4", "", false},
		{put, "OK DONE 4", "a", false},
		{put, "OK DONE 04", "", false},
		{put, "ERR DIGEST", "", true},
	} {
		reply := dbReply{Line: tc.line, Payload: []byte(tc.payload)}
		if reply.valid(tc.op) != tc.valid {
			t.Errorf("unexpected validation of %q with %d bytes", tc.line, len(tc.payload))
		}
	}
}
