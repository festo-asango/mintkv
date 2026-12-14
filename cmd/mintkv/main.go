// Command mintkv runs a Redis-compatible key/value server.
//
//	mintkv -addr :6380 -aof appendonly.aof -appendfsync everysec
//	redis-cli -p 6380
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/festo-asango/mintkv/internal/server"
)

func main() {
	addr := flag.String("addr", ":6380", "listen address")
	aof := flag.String("aof", "", "append-only file path (empty = in-memory only)")
	fsync := flag.String("appendfsync", "everysec", "always | everysec | no")
	pass := flag.String("requirepass", "", "require AUTH with this password")
	flag.Parse()

	policy := map[string]server.FsyncPolicy{
		"always": server.FsyncAlways, "everysec": server.FsyncEverySec, "no": server.FsyncNo,
	}[*fsync]

	logger := log.New(os.Stderr, "mintkv ", log.LstdFlags)
	srv, err := server.New(server.Config{Addr: *addr, AOFPath: *aof, Fsync: policy, Logger: logger, Password: *pass})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sig
		logger.Println("shutting down, flushing AOF")
		srv.Close()
	}()

	err = srv.ListenAndServe()
	// Serve returns as soon as the listener closes, which can be before the
	// signal handler has flushed the AOF. Close is idempotent and blocks until
	// the first call has finished, so this waits for a clean shutdown.
	if cerr := srv.Close(); cerr != nil {
		fmt.Fprintln(os.Stderr, "closing AOF:", cerr)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
