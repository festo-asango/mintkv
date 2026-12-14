package server

import (
	"bufio"
	"errors"
	"io"
	"os"
	"sync"
	"time"

	"github.com/festo-asango/mintkv/internal/resp"
)

// FsyncPolicy mirrors Redis's appendfsync setting.
type FsyncPolicy int

const (
	FsyncAlways   FsyncPolicy = iota // fsync after every write: safest, slowest
	FsyncEverySec                    // fsync once a second: at most ~1s of writes lost
	FsyncNo                          // let the OS decide
)

// AOF is an append-only file of every write command, in RESP format.
// Replaying it on startup rebuilds the dataset. Relative TTLs (EXPIRE, SET EX)
// are logged as absolute PEXPIREAT so a replay does not extend them.
type AOF struct {
	mu     sync.Mutex
	f      *os.File
	w      *bufio.Writer
	policy FsyncPolicy
	dirty  bool
	stop   chan struct{}
	done   chan struct{}
}

func OpenAOF(path string, policy FsyncPolicy) (*AOF, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	a := &AOF{f: f, w: bufio.NewWriter(f), policy: policy, stop: make(chan struct{}), done: make(chan struct{})}
	go a.syncLoop()
	return a, nil
}

func (a *AOF) syncLoop() {
	defer close(a.done)
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-a.stop:
			return
		case <-t.C:
			a.mu.Lock()
			if a.dirty {
				a.w.Flush()
				if a.policy == FsyncEverySec {
					a.f.Sync()
				}
				a.dirty = false
			}
			a.mu.Unlock()
		}
	}
}

func (a *AOF) Append(args ...[]byte) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, err := a.w.Write(resp.Encode(args...)); err != nil {
		return err
	}
	if a.policy == FsyncAlways {
		if err := a.w.Flush(); err != nil {
			return err
		}
		return a.f.Sync()
	}
	a.dirty = true
	return nil
}

func (a *AOF) Close() error {
	close(a.stop)
	<-a.done
	a.mu.Lock()
	defer a.mu.Unlock()
	a.w.Flush()
	a.f.Sync()
	return a.f.Close()
}

// Replay feeds every command in the file to apply. A truncated final command
// (the server died mid-write) is ignored, like redis-check-aof --fix would.
func ReplayAOF(path string, apply func(args [][]byte)) (int, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer f.Close()
	r := resp.NewReader(f)
	n := 0
	for {
		args, err := r.ReadCommand()
		if err == io.EOF || errors.Is(err, io.ErrUnexpectedEOF) {
			return n, nil
		}
		if err != nil {
			return n, err
		}
		if len(args) > 0 {
			apply(args)
			n++
		}
	}
}
