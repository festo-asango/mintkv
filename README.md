# 🌿 mintkv

**A Redis-compatible in-memory database server in Go: speaks the real Redis protocol, works
with `redis-cli` and Redis client libraries, persists to disk, and does pub/sub. Standard library only.**

![CI](https://github.com/sharp-boy799/mintkv/actions/workflows/ci.yml/badge.svg)
![Go](https://img.shields.io/badge/Go-1.22%2B-00ADD8?logo=go&logoColor=white)
![Dependencies](https://img.shields.io/badge/dependencies-stdlib%20only-brightgreen)
![License](https://img.shields.io/badge/license-MIT-green)

```
$ mintkv -addr :6380 -aof appendonly.aof &
$ redis-cli -p 6380
127.0.0.1:6380> SET session:42 "festo" EX 3600
OK
127.0.0.1:6380> TTL session:42
(integer) 3600
127.0.0.1:6380> RPUSH jobs build test deploy
(integer) 3
127.0.0.1:6380> LRANGE jobs 0 -1
1) "build"
2) "test"
3) "deploy"
127.0.0.1:6380> GET jobs
(error) WRONGTYPE Operation against a key holding the wrong kind of value
```

## Benchmarks vs. real Redis

Measured with the official `redis-benchmark` (100k requests, 50 clients), mintkv and Redis 7
on the **same 2-core VM**:

| Command | mintkv | Redis | mintkv / Redis |
|---|---:|---:|---:|
| SET | 87,260 req/s | 101,833 req/s | 86% |
| GET | 92,678 req/s | 94,251 req/s | 98% |
| INCR | 97,371 req/s | 99,900 req/s | 97% |
| LPUSH | 90,334 req/s | 104,384 req/s | 87% |
| LPOP | 104,822 req/s | 114,155 req/s | 92% |
| GET, pipelined ×16 | **1,013,514 req/s** | 1,546,392 req/s | 66% |

Without pipelining, both are limited by network round trips and land close together. With
pipelining, Redis's single-threaded event loop and hand-tuned data structures pull ahead.
That is expected for a ~1,900-line Go codebase, and it's a fair picture of where the
remaining work is.

## Features

| Area | Supported |
|---|---|
| **Protocol** | RESP2 multibulk *and* inline commands (works over `telnet`), binary-safe values, request size limits |
| **Strings** | `SET` (`EX` `PX` `EXAT` `PXAT` `NX` `XX` `KEEPTTL`), `GET`, `MSET`, `MGET`, `SETNX`, `INCR(BY)`, `DECR(BY)` with overflow checks, `APPEND`, `STRLEN` |
| **Lists** | `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE` with negative indices |
| **Hashes** | `HSET`, `HGET`, `HDEL`, `HGETALL`, `HLEN` |
| **Sets** | `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD` |
| **Keys** | `DEL`, `EXISTS`, `TYPE`, `KEYS` (glob), `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `TTL`, `PTTL`, `PERSIST`, `FLUSHALL`, `DBSIZE` |
| **Pub/Sub** | `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`, with subscriber-mode command restrictions as in Redis |
| **Server** | `PING`, `ECHO`, `AUTH` (`-requirepass`), `INFO`, `TIME`, `SELECT 0`, `QUIT` |
| **Persistence** | Append-only file with `appendfsync always / everysec / no`, crash-tolerant replay |

## Design

```mermaid
flowchart LR
    C1[redis-cli] & C2[app client] --> L[TCP listener]
    L --> G1[goroutine per connection]
    G1 --> R[RESP reader] --> D{command table}
    D --> S[(store: RWMutex-guarded map)]
    D --> A[AOF writer] --> F[(appendonly.aof)]
    D --> P[pub/sub hub] --> G2[subscriber connections]
    T[expiry sweeper<br/>every 100 ms] --> S
```

- **Pipelining:** replies are buffered and only flushed when no further command is already
  waiting in the read buffer, so a batch of N commands costs one `write` syscall, not N.
- **Expiry works the way Redis does it:** *lazily* on every access, plus an *active sweep*
  that samples 20 keys with a TTL every 100 ms and repeats while more than 25% were expired.
- **Lists are a ring-buffer deque** with O(1) push and pop at both ends. The first version
  used a slice and prepended with `append`; `redis-benchmark` showed LPUSH collapsing to under
  1,000 req/s as the list grew. The deque fixed it (now 90k req/s), and a randomized test checks
  it against a simple slice model.
- **The AOF records absolute deadlines.** `SET k v EX 100` is logged as `SET` plus
  `PEXPIREAT <unix-ms>`, so replaying the file after a restart doesn't extend a TTL. A
  half-written final command (power cut) is skipped on replay.
- **Clean shutdown:** `SIGTERM` stops accepting connections, closes clients and flushes and
  fsyncs the AOF before the process exits. (The compatibility test caught an early version
  that could exit before the flush.)

## Run it

```bash
go install github.com/sharp-boy799/mintkv/cmd/mintkv@latest
mintkv -addr :6380 -aof appendonly.aof -appendfsync everysec
redis-cli -p 6380 PING
```

Any Redis client library works too, for example Python's `redis.Redis(port=6380)`.

## Testing

```bash
go test -race ./...        # unit and integration tests under the race detector
./scripts/compat.sh        # the official redis-cli against a live server, including a restart
```

- **resp:** multibulk and inline parsing, binary safety, malformed input rejection, encoder round-trip
- **store:** NX/XX/KEEPTTL semantics, WRONGTYPE, integer overflow, lazy and active expiry with
  a fake clock, the deque against a slice model over 5,000 random operations
- **server (over real TCP):** command replies, expiry, **1,000 pipelined commands in one write**,
  pub/sub, AUTH, AOF replay restoring data and absolute TTLs, protocol errors

CI runs everything with `-race` on Linux, macOS and Windows (Go 1.22 and 1.24), plus a job that
installs the real `redis-tools` and runs `redis-cli` and `redis-benchmark` against mintkv.

## Roadmap

- [ ] AOF rewrite (compaction) in the background
- [ ] Sorted sets (`ZADD`, `ZRANGE`) on a skip list
- [ ] `MULTI` / `EXEC` transactions
- [ ] Keyspace sharding to cut lock contention

## License

MIT
