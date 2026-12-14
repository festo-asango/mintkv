// Package server speaks RESP over TCP and executes commands against the store.
package server

import (
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/festo-asango/mintkv/internal/resp"
	"github.com/festo-asango/mintkv/internal/store"
)

type Config struct {
	Addr     string
	AOFPath  string // empty disables persistence
	Fsync    FsyncPolicy
	Logger   *log.Logger
	Password string // empty disables AUTH
}

type Server struct {
	cfg     Config
	store   *store.Store
	aof     *AOF
	pubsub  *PubSub
	ln      net.Listener
	started time.Time

	mu        sync.Mutex
	conns     map[net.Conn]struct{}
	closing   atomic.Bool
	closeOnce sync.Once
	closeErr  error
	wg        sync.WaitGroup

	totalCommands atomic.Int64
	totalConns    atomic.Int64
}

func New(cfg Config) (*Server, error) {
	if cfg.Logger == nil {
		cfg.Logger = log.New(io.Discard, "", 0)
	}
	s := &Server{
		cfg:    cfg,
		store:  store.New(),
		pubsub: NewPubSub(),
		conns:  make(map[net.Conn]struct{}),
	}
	if cfg.AOFPath != "" {
		n, err := ReplayAOF(cfg.AOFPath, func(args [][]byte) { s.execute(nil, args, nil) })
		if err != nil {
			return nil, fmt.Errorf("replaying %s: %w", cfg.AOFPath, err)
		}
		cfg.Logger.Printf("replayed %d commands from %s (%d keys)", n, cfg.AOFPath, s.store.Len())
		if s.aof, err = OpenAOF(cfg.AOFPath, cfg.Fsync); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// Store exposes the keyspace (tests and embedding).
func (s *Server) Store() *store.Store { return s.store }

// ListenAndServe blocks until Close is called.
func (s *Server) ListenAndServe() error {
	ln, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return err
	}
	return s.Serve(ln)
}

func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	s.ln = ln
	s.started = time.Now()
	s.mu.Unlock()
	s.cfg.Logger.Printf("mintkv listening on %s", ln.Addr())

	stopSweep := make(chan struct{})
	go func() {
		t := time.NewTicker(100 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				s.store.SweepExpired()
			case <-stopSweep:
				return
			}
		}
	}()
	defer close(stopSweep)

	for {
		c, err := ln.Accept()
		if err != nil {
			if s.closing.Load() {
				return nil
			}
			return err
		}
		s.totalConns.Add(1)
		s.mu.Lock()
		if s.closing.Load() { // lost a race with Close
			s.mu.Unlock()
			c.Close()
			return nil
		}
		s.conns[c] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		go s.handle(c)
	}
}

// Addr returns the listening address, or nil before Serve has started.
func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return nil
	}
	return s.ln.Addr()
}

// Close stops accepting, closes clients and flushes the AOF. Safe to call twice.
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		s.closing.Store(true)
		s.mu.Lock()
		if s.ln != nil {
			s.ln.Close()
		}
		for c := range s.conns {
			c.Close()
		}
		s.mu.Unlock()
		s.wg.Wait()
		if s.aof != nil {
			s.closeErr = s.aof.Close()
		}
	})
	return s.closeErr
}

// client holds per-connection state.
type client struct {
	conn   net.Conn
	w      *resp.Writer
	wmu    sync.Mutex // pub/sub messages are written from other goroutines
	subs   map[string]struct{}
	authed bool
}

func (c *client) send(fn func(w *resp.Writer)) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	fn(c.w)
	c.w.Flush()
}

func (s *Server) handle(conn net.Conn) {
	defer s.wg.Done()
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		conn.Close()
	}()
	r := resp.NewReader(conn)
	c := &client{conn: conn, w: resp.NewWriter(conn), subs: map[string]struct{}{}, authed: s.cfg.Password == ""}
	defer s.pubsub.UnsubscribeAll(c)

	for {
		args, err := r.ReadCommand()
		if err != nil {
			if errors.Is(err, resp.ErrProtocol) {
				c.send(func(w *resp.Writer) { w.Error("ERR " + err.Error()) })
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		s.totalCommands.Add(1)
		quit := false
		c.wmu.Lock()
		quit = s.execute(c, args, c.w)
		// Pipelining: only flush when no further commands are already buffered,
		// so a batch of N commands costs one write syscall, not N.
		if r.Buffered() == 0 || quit {
			c.w.Flush()
		}
		c.wmu.Unlock()
		if quit {
			return
		}
	}
}

// execute runs one command. c and w are nil during AOF replay.
// It returns true if the connection should be closed.
func (s *Server) execute(c *client, args [][]byte, w *resp.Writer) bool {
	name := strings.ToUpper(string(args[0]))
	cmd, ok := commands[name]
	if w == nil {
		w = resp.NewWriter(io.Discard)
	}
	if !ok {
		w.Error(fmt.Sprintf("ERR unknown command '%s'", args[0]))
		return false
	}
	if (cmd.arity > 0 && len(args) != cmd.arity) || (cmd.arity < 0 && len(args) < -cmd.arity) {
		w.Error(fmt.Sprintf("ERR wrong number of arguments for '%s' command", strings.ToLower(name)))
		return false
	}
	if c != nil && !c.authed && name != "AUTH" && name != "PING" && name != "QUIT" {
		w.Error("NOAUTH Authentication required.")
		return false
	}
	if c != nil && len(c.subs) > 0 && !cmd.pubsubOK {
		w.Error(fmt.Sprintf("ERR Can't execute '%s': only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT are allowed in this context", strings.ToLower(name)))
		return false
	}
	ctx := &cmdCtx{s: s, c: c, w: w, args: args}
	cmd.fn(ctx)
	if cmd.write && ctx.ok && s.aof != nil && c != nil {
		log := ctx.aofArgs
		if log == nil {
			log = [][][]byte{args}
		}
		for _, entry := range log {
			if err := s.aof.Append(entry...); err != nil {
				s.cfg.Logger.Printf("AOF write failed: %v", err)
			}
		}
	}
	return ctx.quit
}
