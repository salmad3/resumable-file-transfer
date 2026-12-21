package main

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"syscall"
	"time"
)

const (
	chunkLimit   = 1 << 20
	objectLimit  = 64 << 20
	storageError = "ERR IO"
)

// Hold the root lock for the process lifetime, without keeping a file
// descriptor open for each tenant.
type service struct {
	root     *os.Root
	lock     *os.File
	accounts []account
	limit    int
}

type account struct {
	mu      sync.Mutex
	counted bool
	used    int
}

type transfer struct {
	op, hash            string
	size, offset, total int
	data                []byte
}

func parseTransfer(a []string) (transfer, bool) {
	var t transfer
	if len(a) < 2 || !hexValid(a[1], 64) {
		return t, false
	}
	t.op, t.hash = a[0], a[1]
	var ok bool
	switch {
	case len(a) == 2 && (t.op == "STAT" || t.op == "ABORT"):
		return t, true
	case len(a) == 4 && t.op == "GET":
		if t.offset, ok = decimal(a[2], objectLimit); !ok {
			return t, false
		}
		t.size, ok = decimal(a[3], chunkLimit)
		return t, ok && t.size > 0
	case len(a) == 5 && t.op == "PUT":
		if t.total, ok = decimal(a[2], objectLimit); !ok {
			return t, false
		}
		if t.offset, ok = decimal(a[3], t.total); !ok {
			return t, false
		}
		t.size, ok = decimal(a[4], chunkLimit)
		return t, ok && t.size <= t.total-t.offset && (t.size > 0 || t.total == 0)
	default:
		return t, false
	}
}

func owned(info os.FileInfo, mode os.FileMode) bool {
	return info.Mode() == mode && info.Sys().(*syscall.Stat_t).Uid == uint32(os.Geteuid())
}

// Lstat establishes a no-symlink policy. Verify that the descriptor used
// for directory sync names the same inode before making any changes.
func privateDir(root *os.Root, before os.FileInfo) (*os.File, error) {
	fd, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	now, err := fd.Stat()
	if err != nil || !owned(now, os.ModeDir|0700) || !os.SameFile(now, before) {
		fd.Close()
		return nil, os.ErrPermission
	}
	return fd, nil
}

func newService(root string, tenants, limit int) (*service, error) {
	info, err := os.Lstat(root)
	if err != nil || !owned(info, os.ModeDir|0700) {
		return nil, os.ErrPermission
	}
	dir, err := os.OpenRoot(root)
	if err != nil {
		return nil, err
	}
	file, err := privateDir(dir, info)
	if err != nil {
		dir.Close()
		return nil, err
	}
	s := &service{root: dir, lock: file, limit: limit, accounts: make([]account, tenants)}
	if err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		s.close()
		return nil, err
	}
	return s, nil
}

func (s *service) close() {
	s.lock.Close()
	s.root.Close()
}

func regular(info os.FileInfo) bool {
	return owned(info, 0600) && info.Size() >= 0 && info.Size() <= objectLimit
}

func links(info os.FileInfo) int {
	return int(info.Sys().(*syscall.Stat_t).Nlink)
}

func inventory(dir *os.Root, fd *os.File) (int, error) {
	used := 0
	var stale []string
	for {
		names, err := fd.Readdirnames(128)
		if err != nil && err != io.EOF {
			return 0, err
		}
		for _, name := range names {
			if len(name) != 69 || !hexValid(name[:64], 64) {
				return 0, os.ErrInvalid
			}
			base, suffix := name[:64], name[64:]
			if suffix != ".part" && suffix != ".blob" {
				return 0, os.ErrInvalid
			}
			info, e := dir.Lstat(name)
			if e != nil || !regular(info) {
				return 0, os.ErrInvalid
			}
			peer := base + ".part"
			if suffix == ".part" {
				peer = base + ".blob"
			}
			other, e := dir.Lstat(peer)
			if errors.Is(e, os.ErrNotExist) {
				if links(info) != 1 {
					return 0, os.ErrInvalid
				}
			} else {
				if e != nil || links(info) != 2 || !os.SameFile(info, other) {
					return 0, os.ErrInvalid
				}
				if suffix == ".part" {
					stale = append(stale, name)
					continue
				}
			}
			used++
		}
		if err == io.EOF {
			break
		}
	}
	// Finish an interrupted publication. Sync the surviving name first.
	if err := fd.Sync(); err != nil {
		return 0, err
	}
	for _, name := range stale {
		if err := dir.Remove(name); err != nil {
			return 0, err
		}
	}
	if len(stale) != 0 {
		return used, fd.Sync()
	}
	return used, nil
}

func (s *service) openTenant(name string, a *account) (*os.Root, *os.File, error) {
	if !a.counted {
		if err := s.root.Mkdir(name, 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return nil, nil, err
		}
		if err := s.lock.Sync(); err != nil {
			return nil, nil, err
		}
	}
	info, err := s.root.Lstat(name)
	if err != nil || !owned(info, os.ModeDir|0700) {
		return nil, nil, os.ErrPermission
	}
	dir, err := s.root.OpenRoot(name)
	if err != nil {
		return nil, nil, err
	}
	fd, err := privateDir(dir, info)
	if err != nil {
		dir.Close()
		return nil, nil, err
	}
	if !a.counted {
		if a.used, err = inventory(dir, fd); err != nil {
			fd.Close()
			dir.Close()
			return nil, nil, err
		}
		a.counted = true
	}
	return dir, fd, nil
}

// Discard only a staged object. Completed names are immutable.
func (a *account) discard(dir *os.Root, fd *os.File, stage, reply string) string {
	if dir.Remove(stage) != nil || fd.Sync() != nil {
		return storageError
	}
	a.used--
	return reply
}

func (t *transfer) verify(f *os.File) string {
	t.offset += t.size
	if t.offset != t.total {
		return fmt.Sprintf("OK PART %d", t.offset)
	}
	hash := sha256.New()
	n, err := io.Copy(hash, io.NewSectionReader(f, 0, int64(t.total)))
	if err != nil || n != int64(t.total) {
		return storageError
	}
	if hex.EncodeToString(hash.Sum(nil)) != t.hash {
		return "ERR DIGEST"
	}
	return fmt.Sprintf("OK DONE %d", t.total)
}

func (t *transfer) store(dir *os.Root, fd *os.File, a *account, limit int, create bool) string {
	flags := os.O_RDWR | syscall.O_NONBLOCK
	if create {
		if a.used >= limit {
			return "ERR FULL"
		}
		flags |= os.O_CREATE | os.O_EXCL
	}
	stage := t.hash + ".part"
	f, err := dir.OpenFile(stage, flags, 0600)
	if err != nil {
		return storageError
	}
	if create {
		a.used++
	}
	if _, err := f.WriteAt(t.data, int64(t.offset)); err != nil || f.Sync() != nil {
		// A new upload has no previous prefix to preserve. Remove its
		// reservation even when the first byte could not be written.
		if create {
			if dir.Remove(stage) == nil {
				_ = fd.Sync()
			}
		} else if f.Truncate(int64(t.offset)) == nil {
			_ = f.Sync()
		}
		f.Close()
		return storageError
	}
	reply := t.verify(f)
	if f.Close() != nil || reply == storageError {
		return storageError
	}
	if reply == "ERR DIGEST" {
		return a.discard(dir, fd, stage, reply)
	}
	if t.offset < t.total {
		if create && fd.Sync() != nil {
			return storageError
		}
		return reply
	}
	if dir.Link(stage, t.hash+".blob") != nil || fd.Sync() != nil || dir.Remove(stage) != nil || fd.Sync() != nil {
		return storageError
	}
	return reply
}

func (t *transfer) fetch(dir *os.Root, total int) string {
	if t.offset > total {
		return "ERR OFFSET"
	}
	f, err := dir.OpenFile(t.hash+".blob", os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return storageError
	}
	t.data = make([]byte, min(t.size, total-t.offset))
	_, err = f.ReadAt(t.data, int64(t.offset))
	if f.Close() != nil || err != nil {
		return storageError
	}
	return fmt.Sprintf("OK DATA %d %d", total, len(t.data))
}

func (t *transfer) apply(dir *os.Root, fd *os.File, a *account, limit int) string {
	info, err := dir.Lstat(t.hash + ".blob")
	if err == nil {
		if !regular(info) || links(info) != 1 {
			return storageError
		}
		switch t.op {
		case "STAT":
			return fmt.Sprintf("OK DONE %d", info.Size())
		case "GET":
			return t.fetch(dir, int(info.Size()))
		default:
			return "ERR EXISTS"
		}
	}
	if !errors.Is(err, os.ErrNotExist) {
		return storageError
	}
	if t.op == "GET" {
		return "ERR MISSING"
	}

	stage := t.hash + ".part"
	info, err = dir.Lstat(stage)
	create := errors.Is(err, os.ErrNotExist)
	current := 0
	if !create {
		if err != nil || !regular(info) || links(info) != 1 {
			return storageError
		}
		current = int(info.Size())
	}
	if t.op == "PUT" {
		if current != t.offset {
			return "ERR OFFSET"
		}
		return t.store(dir, fd, a, limit, create)
	}
	if create {
		return "ERR MISSING"
	}
	if t.op == "ABORT" {
		return a.discard(dir, fd, stage, "OK")
	}
	return fmt.Sprintf("OK PART %d", current)
}

func (s *service) operate(r *request, t *transfer) string {
	a := &s.accounts[r.tenant]
	a.mu.Lock()
	defer a.mu.Unlock()
	if !time.Now().Before(r.deadline) {
		return ""
	}
	dir, fd, err := s.openTenant(r.tenantName, a)
	if err != nil {
		a.counted = false
		return storageError
	}
	var reply string
	if time.Now().Before(r.deadline) {
		reply = t.apply(dir, fd, a, s.limit)
	}
	fileErr := fd.Close()
	if dir.Close() != nil || fileErr != nil || reply == storageError {
		// A failed sync or close may have committed a directory change.
		a.counted = false
		return storageError
	}
	return reply
}

func readTransfer(r *request) (transfer, bool) {
	t, ok := parseTransfer(r.args)
	if ok && t.op == "PUT" {
		t.data = make([]byte, t.size)
		if t.size > 0 {
			ok = r.readExact(t.data)
		}
	}
	return t, ok
}

func (s *service) handle(r *request) {
	t, ok := readTransfer(r)
	if !ok {
		r.reply("ERR BAD")
		return
	}
	line := s.operate(r, &t)
	if line != "" && r.reply(line) && t.op == "GET" && line != storageError && len(t.data) > 0 {
		r.writeAll(t.data)
	}
}
