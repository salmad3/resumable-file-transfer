// Each connection carries one authenticated command. The header gate and
// worker pool have separate budgets so incomplete headers cannot hold workers.
package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	workers      = 32
	socketBudget = 5 * time.Second
	maxHeader    = 512
)

type request struct {
	tenant                int
	tenantName, principal string
	args                  []string
	reader                *bufio.Reader
	conn                  net.Conn
	deadline              time.Time
}

func (r *request) reply(line string) bool {
	return r.writeAll([]byte(line + "\n"))
}

func (r *request) readExact(buf []byte) bool {
	_, err := io.ReadFull(r.reader, buf)
	return err == nil
}

func (r *request) writeAll(buf []byte) bool {
	n, err := r.conn.Write(buf)
	return err == nil && n == len(buf)
}

func decimal(s string, max int) (int, bool) {
	if s == "" || (len(s) > 1 && s[0] == '0') {
		return 0, false
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil || n > uint64(max) {
		return 0, false
	}
	return int(n), true
}

func nameValid(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

func hexValid[T ~string | ~[]byte](s T, length int) bool {
	if len(s) != length {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

type backend interface {
	concurrency() int
	handle(*request)
	close()
}

type dispatcher struct {
	tenantLimit int
	accounts    map[[32]byte]identity
	headers     chan struct{}
	jobs        chan *request
	mu          sync.Mutex
	active      []int
}

func (d *dispatcher) admit(r *request) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.active[r.tenant] >= d.tenantLimit {
		return false
	}
	select {
	case d.jobs <- r:
		d.active[r.tenant]++
		return true
	default:
		return false
	}
}

func (d *dispatcher) serveHeader(ctx context.Context, c net.Conn, deadline time.Time) {
	defer func() { <-d.headers }()
	cancel := context.AfterFunc(ctx, func() { c.Close() })
	reader := bufio.NewReaderSize(c, maxHeader+1)
	line, err := reader.ReadSlice('\n')
	// From this point on, shutdown drains an admitted job to its deadline.
	if !cancel() {
		return
	}
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			reject(c, "BAD")
		} else {
			c.Close()
		}
		return
	}
	line = line[:len(line)-1]
	if len(line) == 0 || line[0] == ' ' || line[len(line)-1] == ' ' ||
		!bytes.Contains(line, []byte(" ")) || bytes.Contains(line, []byte("  ")) {
		reject(c, "BAD")
		return
	}
	for _, ch := range line {
		if ch < 32 || ch > 126 {
			reject(c, "BAD")
			return
		}
	}
	sep := bytes.IndexByte(line, ' ')
	id, ok := authenticate(d.accounts, line[:sep])
	clear(line[:sep])
	if !ok {
		reject(c, "AUTH")
		return
	}
	r := &request{
		tenant: id.index, tenantName: id.tenant, principal: id.principal,
		args: strings.Split(string(line[sep+1:]), " "), reader: reader, conn: c, deadline: deadline,
	}
	if !d.admit(r) {
		reject(c, "BUSY")
	}
}

// Flush the response before closing a rejected upload with unread bytes.
// Never let a sender extend the five-second I/O budget.
func finish(c net.Conn) {
	if stream, ok := c.(*net.TCPConn); ok {
		_ = stream.CloseWrite()
	}
	_ = c.Close()
}

func reject(c net.Conn, reason string) {
	io.WriteString(c, "ERR "+reason+"\n")
	finish(c)
}

func (d *dispatcher) worker(s backend) {
	for r := range d.jobs {
		if time.Now().Before(r.deadline) {
			s.handle(r)
		}
		finish(r.conn)
		d.mu.Lock()
		d.active[r.tenant]--
		d.mu.Unlock()
	}
}

type acceptAction uint8

const (
	acceptFatal acceptAction = iota
	acceptRetry
	acceptBackoff
)

// Accept can report network errors from a pending connection. Back off
// on those errors and resource pressure without hiding a broken listener.
func classifyAccept(err error) acceptAction {
	var code syscall.Errno
	if !errors.As(err, &code) {
		return acceptFatal
	}
	switch code {
	case syscall.ECONNRESET, syscall.ECONNABORTED, syscall.EINTR:
		return acceptRetry
	case syscall.EMFILE, syscall.ENFILE, syscall.ENOBUFS, syscall.ENOMEM,
		syscall.ENETDOWN, syscall.ENETUNREACH, syscall.EHOSTDOWN, syscall.EHOSTUNREACH,
		syscall.EPROTO, syscall.ENOPROTOOPT, syscall.EOPNOTSUPP:
		return acceptBackoff
	}
	if isNoNetwork(code) {
		return acceptBackoff
	}
	return acceptFatal
}

func (d *dispatcher) run(ctx context.Context, l net.Listener, s backend) error {
	ctx, stop := context.WithCancel(ctx)
	closeListener := context.AfterFunc(ctx, func() { l.Close() })
	var headers, pool sync.WaitGroup
	for range s.concurrency() {
		pool.Go(func() { d.worker(s) })
	}
	defer func() {
		stop()
		closeListener()
		headers.Wait()
		close(d.jobs)
		pool.Wait()
	}()
	for {
		c, err := l.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			switch classifyAccept(err) {
			case acceptRetry:
				continue
			case acceptBackoff:
				time.Sleep(10 * time.Millisecond)
				continue
			}
			return err
		}
		deadline := time.Now().Add(socketBudget)
		if c.SetDeadline(deadline) != nil {
			c.Close()
			continue
		}
		select {
		case d.headers <- struct{}{}:
			headers.Go(func() { d.serveHeader(ctx, c, deadline) })
		default:
			reject(c, "BUSY")
		}
	}
}

func start(args []string) error {
	if len(args) != 4 {
		return errors.New("usage: go-server PORT MANIFEST ROOT LIMIT")
	}
	port, pok := decimal(args[0], 65535)
	limit, lok := decimal(args[3], 4096)
	if !pok || !lok || limit == 0 {
		return errors.New("invalid port or quota")
	}
	var files syscall.Rlimit
	if syscall.Getrlimit(syscall.RLIMIT_NOFILE, &files) != nil || files.Cur < 256 {
		return errors.New("server needs a descriptor limit of at least 256")
	}
	queue := 1024
	if files.Cur < 512 {
		queue = 32
	} else if files.Cur < 4096 {
		queue = 128
	}
	capacity := min(uint64(2048), files.Cur-uint64(queue)-160)
	accounts, tenants, err := loadManifest(args[1])
	if err != nil {
		return errors.New("could not load credential manifest")
	}
	svc, err := openBackend(args[2], tenants, limit)
	if err != nil {
		return errors.New("could not initialize service")
	}
	defer svc.close()
	d := dispatcher{tenantLimit: svc.concurrency() / 4, accounts: accounts, active: make([]int, tenants), jobs: make(chan *request, queue), headers: make(chan struct{}, capacity)}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
	if err != nil {
		return err
	}
	defer l.Close()
	fmt.Printf("READY %d\n", l.Addr().(*net.TCPAddr).Port)
	return d.run(ctx, l, svc)
}

func main() {
	syscall.Umask(0o077)
	if err := start(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
