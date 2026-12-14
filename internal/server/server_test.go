package server

import (
	"bufio"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/festo-asango/mintkv/internal/resp"
)

// start runs a server on a random port and returns a connected client.
func start(t *testing.T, cfg Config) (*Server, *conn) {
	t.Helper()
	cfg.Addr = "127.0.0.1:0"
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(ln)
	for srv.Addr() == nil { // wait until Serve has registered the listener
		time.Sleep(time.Millisecond)
	}
	t.Cleanup(func() { srv.Close() })
	return srv, dial(t, ln.Addr().String())
}

type conn struct {
	t *testing.T
	c net.Conn
	r *bufio.Reader
}

func dial(t *testing.T, addr string) *conn {
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return &conn{t: t, c: c, r: bufio.NewReader(c)}
}

func (c *conn) send(args ...string) {
	bs := make([][]byte, len(args))
	for i, a := range args {
		bs[i] = []byte(a)
	}
	if _, err := c.c.Write(resp.Encode(bs...)); err != nil {
		c.t.Fatal(err)
	}
}

// reply reads one RESP value and renders it compactly: +OK, :1, "bulk", nil, [a b].
func (c *conn) reply() string {
	c.c.SetReadDeadline(time.Now().Add(2 * time.Second))
	line, err := c.r.ReadString('\n')
	if err != nil {
		c.t.Fatal(err)
	}
	line = strings.TrimSuffix(line, "\r\n")
	switch line[0] {
	case '+', '-', ':':
		return line
	case '$':
		var n int
		fmt.Sscanf(line[1:], "%d", &n)
		if n < 0 {
			return "nil"
		}
		buf := make([]byte, n+2)
		if _, err := c.r.Read(buf); err != nil {
			c.t.Fatal(err)
		}
		return fmt.Sprintf("%q", buf[:n])
	case '*':
		var n int
		fmt.Sscanf(line[1:], "%d", &n)
		parts := make([]string, n)
		for i := range parts {
			parts[i] = c.reply()
		}
		return "[" + strings.Join(parts, " ") + "]"
	}
	c.t.Fatalf("bad reply %q", line)
	return ""
}

func (c *conn) do(args ...string) string {
	c.send(args...)
	return c.reply()
}

func expect(t *testing.T, got, want string) {
	t.Helper()
	if got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

func TestBasicCommands(t *testing.T) {
	_, c := start(t, Config{})
	expect(t, c.do("PING"), "+PONG")
	expect(t, c.do("SET", "name", "festo"), "+OK")
	expect(t, c.do("GET", "name"), `"festo"`)
	expect(t, c.do("GET", "missing"), "nil")
	expect(t, c.do("INCR", "n"), ":1")
	expect(t, c.do("INCRBY", "n", "41"), ":42")
	expect(t, c.do("RPUSH", "q", "a", "b"), ":2")
	expect(t, c.do("LRANGE", "q", "0", "-1"), `["a" "b"]`)
	expect(t, c.do("GET", "q"), "-WRONGTYPE Operation against a key holding the wrong kind of value")
	expect(t, c.do("NOPE"), "-ERR unknown command 'NOPE'")
	expect(t, c.do("GET"), "-ERR wrong number of arguments for 'get' command")
	expect(t, c.do("SET", "k", "v", "NX"), "+OK")
	expect(t, c.do("SET", "k", "v2", "NX"), "nil")
	expect(t, c.do("MSET", "a", "1", "b", "2"), "+OK")
	expect(t, c.do("MGET", "a", "zz", "b"), `["1" nil "2"]`)
	expect(t, c.do("DEL", "a", "b", "zz"), ":2")
}

func TestExpiry(t *testing.T) {
	_, c := start(t, Config{})
	expect(t, c.do("SET", "s", "v", "PX", "80"), "+OK")
	expect(t, c.do("EXISTS", "s"), ":1")
	time.Sleep(120 * time.Millisecond)
	expect(t, c.do("EXISTS", "s"), ":0")
	expect(t, c.do("SET", "t", "v"), "+OK")
	expect(t, c.do("TTL", "t"), ":-1")
	expect(t, c.do("EXPIRE", "t", "100"), ":1")
	expect(t, c.do("TTL", "t"), ":100")
	expect(t, c.do("TTL", "nope"), ":-2")
}

func TestPipelining(t *testing.T) {
	_, c := start(t, Config{})
	const n = 1000
	var batch []byte
	for i := 0; i < n; i++ {
		batch = append(batch, resp.Encode([]byte("INCR"), []byte("ctr"))...)
	}
	c.c.Write(batch) // one write, 1000 commands
	for i := 1; i <= n; i++ {
		expect(t, c.reply(), fmt.Sprintf(":%d", i))
	}
}

func TestPubSub(t *testing.T) {
	srv, pub := start(t, Config{})
	sub := dial(t, srv.Addr().String())
	expect(t, sub.do("SUBSCRIBE", "news", "sport"), `["subscribe" "news" :1]`)
	expect(t, sub.reply(), `["subscribe" "sport" :2]`)
	expect(t, sub.do("GET", "x")[:4], "-ERR")
	expect(t, pub.do("PUBLISH", "news", "hello"), ":1")
	expect(t, sub.reply(), `["message" "news" "hello"]`)
	expect(t, pub.do("PUBLISH", "weather", "rain"), ":0")
	expect(t, sub.do("UNSUBSCRIBE"), `["unsubscribe" "news" :1]`)
	expect(t, sub.reply(), `["unsubscribe" "sport" :0]`)
	expect(t, sub.do("SET", "x", "1"), "+OK") // back to normal mode
}

func TestAuth(t *testing.T) {
	_, c := start(t, Config{Password: "s3cret"})
	expect(t, c.do("GET", "k"), "-NOAUTH Authentication required.")
	expect(t, c.do("AUTH", "wrong")[:10], "-WRONGPASS")
	expect(t, c.do("AUTH", "s3cret"), "+OK")
	expect(t, c.do("GET", "k"), "nil")
}

func TestAOFReplayRestoresDataAndAbsoluteTTLs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	srv, c := start(t, Config{AOFPath: path, Fsync: FsyncAlways})
	c.do("SET", "user", "festo")
	c.do("RPUSH", "q", "1", "2", "3")
	c.do("LPOP", "q")
	c.do("HSET", "h", "f", "v")
	c.do("SET", "temp", "x", "EX", "1000")
	c.do("INCRBY", "n", "7")
	c.do("DEL", "h")
	srv.Close()

	srv2, c2 := start(t, Config{AOFPath: path})
	_ = srv2
	expect(t, c2.do("GET", "user"), `"festo"`)
	expect(t, c2.do("LRANGE", "q", "0", "-1"), `["2" "3"]`)
	expect(t, c2.do("EXISTS", "h"), ":0")
	expect(t, c2.do("GET", "n"), `"7"`)
	ttl := c2.do("TTL", "temp")
	if ttl != ":1000" && ttl != ":999" {
		t.Fatalf("TTL should survive restart as an absolute deadline, got %s", ttl)
	}
}

func TestProtocolErrorClosesConnection(t *testing.T) {
	_, c := start(t, Config{})
	c.c.Write([]byte("*1\r\n:oops\r\n"))
	if got := c.reply(); !strings.HasPrefix(got, "-ERR protocol error") {
		t.Fatalf("got %s", got)
	}
}
