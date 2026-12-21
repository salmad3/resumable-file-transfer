package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"strings"
	"syscall"
)

type identity struct {
	tenant, principal string
	index             int
}

func authenticate(accounts map[[32]byte]identity, secret []byte) (identity, bool) {
	if !hexValid(secret, 64) {
		return identity{}, false
	}
	id, ok := accounts[sha256.Sum256(secret)]
	return id, ok
}

func loadManifest(path string) (map[[32]byte]identity, int, error) {
	const maxKeys = 65536
	bad := errors.New("invalid manifest")
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 ||
		info.Size() > maxKeys*195 || int(info.Sys().(*syscall.Stat_t).Uid) != os.Geteuid() {
		return nil, 0, bad
	}
	accounts := make(map[[32]byte]identity)
	tenants := make(map[string]int)
	reader := bufio.NewReaderSize(f, 195)
	for {
		line, err := reader.ReadSlice('\n')
		if err == io.EOF && len(line) == 0 {
			break
		}
		if err != nil || len(accounts) >= maxKeys {
			return nil, 0, bad
		}
		fields := strings.Split(string(line[:len(line)-1]), " ")
		if len(fields) != 3 || !hexValid(fields[0], 64) || !nameValid(fields[1]) || !nameValid(fields[2]) {
			return nil, 0, bad
		}
		var digest [32]byte
		if _, err = hex.Decode(digest[:], []byte(fields[0])); err != nil {
			return nil, 0, bad
		}
		if _, ok := accounts[digest]; ok {
			return nil, 0, bad
		}
		name := fields[1]
		if _, ok := tenants[name]; !ok {
			tenants[name] = len(tenants)
		}
		accounts[digest] = identity{name, fields[2], tenants[name]}
	}
	if len(accounts) == 0 {
		return nil, 0, bad
	}
	return accounts, len(tenants), nil
}
