package server

import (
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/festo-asango/mintkv/internal/resp"
	"github.com/festo-asango/mintkv/internal/store"
)

type cmdCtx struct {
	s       *Server
	c       *client
	w       *resp.Writer
	args    [][]byte
	ok      bool       // command succeeded and (if a write) should be logged
	aofArgs [][][]byte // override what goes into the AOF
	quit    bool
}

func (x *cmdCtx) str(i int) string { return string(x.args[i]) }

func (x *cmdCtx) int(i int) (int64, bool) {
	n, err := strconv.ParseInt(string(x.args[i]), 10, 64)
	if err != nil {
		x.w.Error(store.ErrNotInt.Error())
		return 0, false
	}
	return n, true
}

// fail writes an error reply; it reports whether err was non-nil.
func (x *cmdCtx) fail(err error) bool {
	if err != nil {
		x.w.Error(err.Error())
		return true
	}
	return false
}

func (x *cmdCtx) strs(from int) []string {
	out := make([]string, 0, len(x.args)-from)
	for _, a := range x.args[from:] {
		out = append(out, string(a))
	}
	return out
}

func ms(n int64) []byte { return []byte(strconv.FormatInt(n, 10)) }

type command struct {
	fn       func(*cmdCtx)
	arity    int  // exact if > 0, minimum if < 0 (includes the command name)
	write    bool // logged to the AOF
	pubsubOK bool // allowed while subscribed
}

var commands map[string]command

func init() {
	commands = map[string]command{
		// connection
		"PING":    {fn: cmdPing, arity: -1, pubsubOK: true},
		"ECHO":    {fn: func(x *cmdCtx) { x.w.Bulk(x.args[1]) }, arity: 2},
		"QUIT":    {fn: func(x *cmdCtx) { x.w.Simple("OK"); x.quit = true }, arity: 1, pubsubOK: true},
		"AUTH":    {fn: cmdAuth, arity: 2},
		"SELECT":  {fn: cmdSelect, arity: 2},
		"COMMAND": {fn: func(x *cmdCtx) { x.w.ArrayHeader(0) }, arity: -1},
		"CONFIG":  {fn: func(x *cmdCtx) { x.w.ArrayHeader(0) }, arity: -2},
		"CLIENT":  {fn: func(x *cmdCtx) { x.w.Simple("OK") }, arity: -2},
		"INFO":    {fn: cmdInfo, arity: -1},
		"DBSIZE":  {fn: func(x *cmdCtx) { x.w.Int(int64(len(x.s.store.Keys("*")))) }, arity: 1},
		"TIME":    {fn: cmdTime, arity: 1},

		// keys
		"DEL":       {fn: cmdDel, arity: -2, write: true},
		"UNLINK":    {fn: cmdDel, arity: -2, write: true},
		"EXISTS":    {fn: func(x *cmdCtx) { x.w.Int(int64(x.s.store.Exists(x.strs(1)...))) }, arity: -2},
		"TYPE":      {fn: func(x *cmdCtx) { x.w.Simple(x.s.store.Type(x.str(1))) }, arity: 2},
		"KEYS":      {fn: cmdKeys, arity: 2},
		"EXPIRE":    {fn: expireCmd(1000, false), arity: 3, write: true},
		"PEXPIRE":   {fn: expireCmd(1, false), arity: 3, write: true},
		"EXPIREAT":  {fn: expireCmd(1000, true), arity: 3, write: true},
		"PEXPIREAT": {fn: expireCmd(1, true), arity: 3, write: true},
		"TTL":       {fn: ttlCmd(1000), arity: 2},
		"PTTL":      {fn: ttlCmd(1), arity: 2},
		"PERSIST":   {fn: cmdPersist, arity: 2, write: true},
		"FLUSHALL":  {fn: cmdFlush, arity: -1, write: true},
		"FLUSHDB":   {fn: cmdFlush, arity: -1, write: true},

		// strings
		"SET":    {fn: cmdSet, arity: -3, write: true},
		"SETNX":  {fn: cmdSetNX, arity: 3, write: true},
		"GET":    {fn: cmdGet, arity: 2},
		"MSET":   {fn: cmdMSet, arity: -3, write: true},
		"MGET":   {fn: cmdMGet, arity: -2},
		"INCR":   {fn: incrCmd(1, false), arity: 2, write: true},
		"DECR":   {fn: incrCmd(-1, false), arity: 2, write: true},
		"INCRBY": {fn: incrCmd(1, true), arity: 3, write: true},
		"DECRBY": {fn: incrCmd(-1, true), arity: 3, write: true},
		"APPEND": {fn: cmdAppend, arity: 3, write: true},
		"STRLEN": {fn: cmdStrlen, arity: 2},

		// lists
		"LPUSH":  {fn: pushCmd(true), arity: -3, write: true},
		"RPUSH":  {fn: pushCmd(false), arity: -3, write: true},
		"LPOP":   {fn: popCmd(true), arity: 2, write: true},
		"RPOP":   {fn: popCmd(false), arity: 2, write: true},
		"LLEN":   {fn: cmdLLen, arity: 2},
		"LRANGE": {fn: cmdLRange, arity: 4},

		// hashes
		"HSET":    {fn: cmdHSet, arity: -4, write: true},
		"HGET":    {fn: cmdHGet, arity: 3},
		"HDEL":    {fn: cmdHDel, arity: -3, write: true},
		"HGETALL": {fn: cmdHGetAll, arity: 2},
		"HLEN":    {fn: cmdHLen, arity: 2},

		// sets
		"SADD":      {fn: cmdSAdd, arity: -3, write: true},
		"SREM":      {fn: cmdSRem, arity: -3, write: true},
		"SMEMBERS":  {fn: cmdSMembers, arity: 2},
		"SISMEMBER": {fn: cmdSIsMember, arity: 3},
		"SCARD":     {fn: cmdSCard, arity: 2},

		// pub/sub
		"PUBLISH":     {fn: cmdPublish, arity: 3},
		"SUBSCRIBE":   {fn: cmdSubscribe, arity: -2, pubsubOK: true},
		"UNSUBSCRIBE": {fn: cmdUnsubscribe, arity: -1, pubsubOK: true},
	}
}

// ----------------------------------------------------------- connection

func cmdPing(x *cmdCtx) {
	if x.c != nil && len(x.c.subs) > 0 { // RESP2 rule: PING in subscribed mode replies with an array
		x.w.ArrayHeader(2)
		x.w.BulkString("pong")
		if len(x.args) > 1 {
			x.w.Bulk(x.args[1])
		} else {
			x.w.BulkString("")
		}
		return
	}
	if len(x.args) > 1 {
		x.w.Bulk(x.args[1])
		return
	}
	x.w.Simple("PONG")
}

func cmdAuth(x *cmdCtx) {
	if x.s.cfg.Password == "" {
		x.w.Error("ERR AUTH <password> called without any password configured for the default user")
		return
	}
	if x.str(1) != x.s.cfg.Password {
		x.w.Error("WRONGPASS invalid username-password pair or user is disabled.")
		return
	}
	if x.c != nil {
		x.c.authed = true
	}
	x.w.Simple("OK")
}

func cmdSelect(x *cmdCtx) {
	if x.str(1) != "0" {
		x.w.Error("ERR DB index is out of range (mintkv has a single database)")
		return
	}
	x.w.Simple("OK")
}

func cmdTime(x *cmdCtx) {
	now := time.Now()
	x.w.ArrayHeader(2)
	x.w.BulkString(strconv.FormatInt(now.Unix(), 10))
	x.w.BulkString(strconv.Itoa(now.Nanosecond() / 1000))
}

func cmdInfo(x *cmdCtx) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	x.s.mu.Lock()
	clients := len(x.s.conns)
	started := x.s.started
	x.s.mu.Unlock()
	aof := 0
	if x.s.aof != nil {
		aof = 1
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# Server\r\nmintkv_version:0.1.0\r\ngo_version:%s\r\nuptime_in_seconds:%d\r\n\r\n",
		runtime.Version(), int(time.Since(started).Seconds()))
	fmt.Fprintf(&b, "# Clients\r\nconnected_clients:%d\r\n\r\n", clients)
	fmt.Fprintf(&b, "# Memory\r\nused_memory:%d\r\n\r\n", m.HeapAlloc)
	fmt.Fprintf(&b, "# Persistence\r\naof_enabled:%d\r\n\r\n", aof)
	fmt.Fprintf(&b, "# Stats\r\ntotal_connections_received:%d\r\ntotal_commands_processed:%d\r\n\r\n",
		x.s.totalConns.Load(), x.s.totalCommands.Load())
	fmt.Fprintf(&b, "# Keyspace\r\ndb0:keys=%d\r\n", x.s.store.Len())
	x.w.BulkString(b.String())
}

// ------------------------------------------------------------------ keys

func cmdDel(x *cmdCtx) {
	x.w.Int(int64(x.s.store.Del(x.strs(1)...)))
	x.ok = true
}

func cmdKeys(x *cmdCtx) {
	keys := x.s.store.Keys(x.str(1))
	x.w.ArrayHeader(len(keys))
	for _, k := range keys {
		x.w.BulkString(k)
	}
}

// expireCmd covers EXPIRE / PEXPIRE / EXPIREAT / PEXPIREAT.
// The AOF always records the absolute PEXPIREAT form.
func expireCmd(unit int64, absolute bool) func(*cmdCtx) {
	return func(x *cmdCtx) {
		n, ok := x.int(2)
		if !ok {
			return
		}
		at := n * unit
		if !absolute {
			at += x.s.store.Now()
		}
		if x.s.store.ExpireAt(x.str(1), at) {
			x.w.Int(1)
			x.ok = true
			x.aofArgs = [][][]byte{{[]byte("PEXPIREAT"), x.args[1], ms(at)}}
		} else {
			x.w.Int(0)
		}
	}
}

func ttlCmd(unit int64) func(*cmdCtx) {
	return func(x *cmdCtx) {
		t := x.s.store.PTTL(x.str(1))
		if t >= 0 {
			t = (t + unit/2) / unit // round to the nearest second, as Redis does
		}
		x.w.Int(t)
	}
}

func cmdPersist(x *cmdCtx) {
	if x.s.store.Persist(x.str(1)) {
		x.w.Int(1)
		x.ok = true
	} else {
		x.w.Int(0)
	}
}

func cmdFlush(x *cmdCtx) {
	x.s.store.Flush()
	x.w.Simple("OK")
	x.ok = true
}

// --------------------------------------------------------------- strings

func cmdSet(x *cmdCtx) {
	var o store.SetOpts
	for i := 3; i < len(x.args); i++ {
		opt := strings.ToUpper(x.str(i))
		switch opt {
		case "NX":
			o.NX = true
		case "XX":
			o.XX = true
		case "KEEPTTL":
			o.KeepTTL = true
		case "EX", "PX", "EXAT", "PXAT":
			if i+1 >= len(x.args) {
				x.w.Error("ERR syntax error")
				return
			}
			i++
			n, err := strconv.ParseInt(x.str(i), 10, 64)
			if err != nil || n <= 0 {
				x.w.Error("ERR invalid expire time in 'set' command")
				return
			}
			switch opt {
			case "EX":
				o.ExpireAt = x.s.store.Now() + n*1000
			case "PX":
				o.ExpireAt = x.s.store.Now() + n
			case "EXAT":
				o.ExpireAt = n * 1000
			case "PXAT":
				o.ExpireAt = n
			}
		default:
			x.w.Error("ERR syntax error")
			return
		}
	}
	if (o.NX && o.XX) || (o.KeepTTL && o.ExpireAt != 0) {
		x.w.Error("ERR syntax error")
		return
	}
	if !x.s.store.Set(x.str(1), x.args[2], o) {
		x.w.Null()
		return
	}
	x.w.Simple("OK")
	x.ok = true
	if o.ExpireAt != 0 {
		x.aofArgs = [][][]byte{
			{[]byte("SET"), x.args[1], x.args[2]},
			{[]byte("PEXPIREAT"), x.args[1], ms(o.ExpireAt)},
		}
	}
}

func cmdSetNX(x *cmdCtx) {
	if x.s.store.Set(x.str(1), x.args[2], store.SetOpts{NX: true}) {
		x.w.Int(1)
		x.ok = true
		x.aofArgs = [][][]byte{{[]byte("SET"), x.args[1], x.args[2]}}
	} else {
		x.w.Int(0)
	}
}

func cmdGet(x *cmdCtx) {
	v, err := x.s.store.Get(x.str(1))
	if x.fail(err) {
		return
	}
	if v == nil {
		x.w.Null()
		return
	}
	x.w.Bulk(v)
}

func cmdMSet(x *cmdCtx) {
	if len(x.args)%2 != 1 {
		x.w.Error("ERR wrong number of arguments for 'mset' command")
		return
	}
	for i := 1; i < len(x.args); i += 2 {
		x.s.store.Set(x.str(i), x.args[i+1], store.SetOpts{})
	}
	x.w.Simple("OK")
	x.ok = true
}

func cmdMGet(x *cmdCtx) {
	out := make([][]byte, 0, len(x.args)-1)
	for _, k := range x.args[1:] {
		v, err := x.s.store.Get(string(k))
		if err != nil {
			v = nil // MGET returns nil for wrong-type keys rather than failing
		}
		out = append(out, v)
	}
	x.w.BulkArray(out)
}

func incrCmd(sign int64, hasArg bool) func(*cmdCtx) {
	return func(x *cmdCtx) {
		delta := sign
		if hasArg {
			n, ok := x.int(2)
			if !ok {
				return
			}
			delta = sign * n
		}
		v, err := x.s.store.IncrBy(x.str(1), delta)
		if x.fail(err) {
			return
		}
		x.w.Int(v)
		x.ok = true
	}
}

func cmdAppend(x *cmdCtx) {
	n, err := x.s.store.Append(x.str(1), x.args[2])
	if x.fail(err) {
		return
	}
	x.w.Int(int64(n))
	x.ok = true
}

func cmdStrlen(x *cmdCtx) {
	v, err := x.s.store.Get(x.str(1))
	if x.fail(err) {
		return
	}
	x.w.Int(int64(len(v)))
}

// ----------------------------------------------------------------- lists

func pushCmd(left bool) func(*cmdCtx) {
	return func(x *cmdCtx) {
		n, err := x.s.store.Push(x.str(1), left, x.args[2:]...)
		if x.fail(err) {
			return
		}
		x.w.Int(int64(n))
		x.ok = true
	}
}

func popCmd(left bool) func(*cmdCtx) {
	return func(x *cmdCtx) {
		v, err := x.s.store.Pop(x.str(1), left)
		if x.fail(err) {
			return
		}
		if v == nil {
			x.w.Null()
			return
		}
		x.w.Bulk(v)
		x.ok = true
	}
}

func cmdLLen(x *cmdCtx) {
	n, err := x.s.store.LLen(x.str(1))
	if x.fail(err) {
		return
	}
	x.w.Int(int64(n))
}

func cmdLRange(x *cmdCtx) {
	start, ok1 := x.int(2)
	if !ok1 {
		return
	}
	stop, ok2 := x.int(3)
	if !ok2 {
		return
	}
	items, err := x.s.store.LRange(x.str(1), int(start), int(stop))
	if x.fail(err) {
		return
	}
	x.w.BulkArray(items)
}

// ---------------------------------------------------------------- hashes

func cmdHSet(x *cmdCtx) {
	if len(x.args)%2 != 0 {
		x.w.Error("ERR wrong number of arguments for 'hset' command")
		return
	}
	n, err := x.s.store.HSet(x.str(1), x.args[2:]...)
	if x.fail(err) {
		return
	}
	x.w.Int(int64(n))
	x.ok = true
}

func cmdHGet(x *cmdCtx) {
	v, err := x.s.store.HGet(x.str(1), x.str(2))
	if x.fail(err) {
		return
	}
	if v == nil {
		x.w.Null()
		return
	}
	x.w.Bulk(v)
}

func cmdHDel(x *cmdCtx) {
	n, err := x.s.store.HDel(x.str(1), x.strs(2)...)
	if x.fail(err) {
		return
	}
	x.w.Int(int64(n))
	x.ok = true
}

func cmdHGetAll(x *cmdCtx) {
	items, err := x.s.store.HGetAll(x.str(1))
	if x.fail(err) {
		return
	}
	x.w.BulkArray(items)
}

func cmdHLen(x *cmdCtx) {
	n, err := x.s.store.HLen(x.str(1))
	if x.fail(err) {
		return
	}
	x.w.Int(int64(n))
}

// ------------------------------------------------------------------ sets

func cmdSAdd(x *cmdCtx) {
	n, err := x.s.store.SAdd(x.str(1), x.args[2:]...)
	if x.fail(err) {
		return
	}
	x.w.Int(int64(n))
	x.ok = true
}

func cmdSRem(x *cmdCtx) {
	n, err := x.s.store.SRem(x.str(1), x.args[2:]...)
	if x.fail(err) {
		return
	}
	x.w.Int(int64(n))
	x.ok = true
}

func cmdSMembers(x *cmdCtx) {
	items, err := x.s.store.SMembers(x.str(1))
	if x.fail(err) {
		return
	}
	x.w.BulkArray(items)
}

func cmdSIsMember(x *cmdCtx) {
	ok, err := x.s.store.SIsMember(x.str(1), x.args[2])
	if x.fail(err) {
		return
	}
	if ok {
		x.w.Int(1)
	} else {
		x.w.Int(0)
	}
}

func cmdSCard(x *cmdCtx) {
	n, err := x.s.store.SCard(x.str(1))
	if x.fail(err) {
		return
	}
	x.w.Int(int64(n))
}

// --------------------------------------------------------------- pub/sub

func cmdPublish(x *cmdCtx) {
	x.w.Int(int64(x.s.pubsub.Publish(x.str(1), x.args[2])))
}

func cmdSubscribe(x *cmdCtx) {
	if x.c == nil {
		return
	}
	for _, ch := range x.strs(1) {
		n := x.s.pubsub.Subscribe(x.c, ch)
		x.w.ArrayHeader(3)
		x.w.BulkString("subscribe")
		x.w.BulkString(ch)
		x.w.Int(int64(n))
	}
}

func cmdUnsubscribe(x *cmdCtx) {
	if x.c == nil {
		return
	}
	chans := x.strs(1)
	if len(chans) == 0 {
		chans = x.s.pubsub.subscribed(x.c)
	}
	if len(chans) == 0 {
		x.w.ArrayHeader(3)
		x.w.BulkString("unsubscribe")
		x.w.Null()
		x.w.Int(0)
		return
	}
	for _, ch := range chans {
		n := x.s.pubsub.Unsubscribe(x.c, ch)
		x.w.ArrayHeader(3)
		x.w.BulkString("unsubscribe")
		x.w.BulkString(ch)
		x.w.Int(int64(n))
	}
}
