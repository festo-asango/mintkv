#!/usr/bin/env bash
# Drive mintkv with the official redis-cli and compare every reply.
set -euo pipefail
PORT=${PORT:-6399}
BIN=${BIN:-./mintkv}
AOF=$(mktemp -u)

"$BIN" -addr 127.0.0.1:$PORT -aof "$AOF" 2>/dev/null &
PID=$!
trap 'kill $PID 2>/dev/null || true; rm -f "$AOF"' EXIT
sleep 0.5

fail=0
check() { # check "<expected>" args...
  local want=$1; shift
  local got
  got=$(redis-cli -p $PORT "$@" | tr '\n' ' ' | sed 's/ $//')
  if [[ "$got" == "$want" ]]; then echo "ok    $*"; else echo "FAIL  $*  -> got [$got] want [$want]"; fail=1; fi
}

check "PONG"            PING
check "OK"              SET greeting "hello world"
check "hello world"     GET greeting
check "1"               INCR visits
check "42"              INCRBY visits 41
check "3"               RPUSH queue a b c
check "4"               LPUSH queue z
check "z a b c"         LRANGE queue 0 -1
check "2"               HSET user:1 name Festo lang Go
check "lang Go name Festo" HGETALL user:1
check "2"               SADD tags go redis go
check "go redis"        SMEMBERS tags
check "hash"            TYPE user:1
check "OK"              SET session abc EX 100
check "100"             TTL session

# persistence: restart and read back
kill -TERM $PID; wait $PID 2>/dev/null || true
"$BIN" -addr 127.0.0.1:$PORT -aof "$AOF" 2>/dev/null &
PID=$!
sleep 0.5
check "hello world"     GET greeting
check "42"              GET visits
check "z a b c"         LRANGE queue 0 -1

exit $fail
