// Package store is the in-memory keyspace: strings, lists, hashes and sets with
// millisecond expiry.
//
// Expiry works the way Redis does it:
//   - lazily: every access checks the key's deadline and deletes it if passed;
//   - actively: a background sweep samples keys that have a TTL and deletes the
//     expired ones, repeating while more than 25% of a sample was expired.
package store

import (
	"errors"
	"path"
	"sort"
	"strconv"
	"sync"
	"time"
)

var (
	ErrWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	ErrNotInt    = errors.New("ERR value is not an integer or out of range")
	ErrOverflow  = errors.New("ERR increment or decrement would overflow")
)

type Kind uint8

const (
	KindString Kind = iota
	KindList
	KindHash
	KindSet
)

func (k Kind) String() string {
	return [...]string{"string", "list", "hash", "set"}[k]
}

type entry struct {
	kind     Kind
	str      []byte
	list     *deque
	hash     map[string][]byte
	set      map[string]struct{}
	expireAt int64 // unix ms; 0 = no expiry
}

// Store is safe for concurrent use.
type Store struct {
	mu       sync.RWMutex
	data     map[string]*entry
	expiring map[string]struct{} // keys that carry a TTL, for the active sweep
	now      func() int64        // unix ms; replaceable in tests
}

func New() *Store {
	return &Store{
		data:     make(map[string]*entry),
		expiring: make(map[string]struct{}),
		now:      func() int64 { return time.Now().UnixMilli() },
	}
}

// SetClock replaces the time source (tests).
func (s *Store) SetClock(now func() int64) { s.now = now }

func (s *Store) Now() int64 { return s.now() }

// get returns the live entry for key, deleting it first if it has expired.
// Caller must hold the write lock.
func (s *Store) get(key string) *entry {
	e := s.data[key]
	if e == nil {
		return nil
	}
	if e.expireAt != 0 && e.expireAt <= s.now() {
		s.del(key)
		return nil
	}
	return e
}

func (s *Store) del(key string) {
	delete(s.data, key)
	delete(s.expiring, key)
}

func (s *Store) typed(key string, k Kind) (*entry, error) {
	e := s.get(key)
	if e != nil && e.kind != k {
		return nil, ErrWrongType
	}
	return e, nil
}

// ------------------------------------------------------------------ keys

func (s *Store) Del(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, k := range keys {
		if s.get(k) != nil {
			s.del(k)
			n++
		}
	}
	return n
}

func (s *Store) Exists(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, k := range keys {
		if s.get(k) != nil {
			n++
		}
	}
	return n
}

func (s *Store) Type(key string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.get(key); e != nil {
		return e.kind.String()
	}
	return "none"
}

// ExpireAt sets an absolute deadline in unix ms. Returns false if the key is missing.
func (s *Store) ExpireAt(key string, ms int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.get(key)
	if e == nil {
		return false
	}
	if ms <= s.now() {
		s.del(key)
		return true
	}
	e.expireAt = ms
	s.expiring[key] = struct{}{}
	return true
}

func (s *Store) Persist(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.get(key)
	if e == nil || e.expireAt == 0 {
		return false
	}
	e.expireAt = 0
	delete(s.expiring, key)
	return true
}

// PTTL returns -2 if the key does not exist, -1 if it has no expiry, else ms left.
func (s *Store) PTTL(key string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.get(key)
	switch {
	case e == nil:
		return -2
	case e.expireAt == 0:
		return -1
	default:
		return e.expireAt - s.now()
	}
}

// Keys returns live keys matching a glob pattern (*, ?, [abc]), sorted.
func (s *Store) Keys(pattern string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for k := range s.data {
		if s.get(k) == nil {
			continue
		}
		if ok, _ := path.Match(pattern, k); ok {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

func (s *Store) Flush() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = make(map[string]*entry)
	s.expiring = make(map[string]struct{})
}

// SweepExpired is the active expiry cycle. It samples up to 20 keys with a TTL,
// deletes the expired ones, and repeats while more than a quarter were expired.
func (s *Store) SweepExpired() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for {
		sampled, expired := 0, 0
		now := s.now()
		for k := range s.expiring { // Go map iteration order is randomised: a free sample
			if sampled == 20 {
				break
			}
			sampled++
			if e := s.data[k]; e == nil || e.expireAt <= now {
				s.del(k)
				expired++
			}
		}
		total += expired
		if sampled == 0 || expired*4 <= sampled {
			return total
		}
	}
}

// ---------------------------------------------------------------- strings

type SetOpts struct {
	ExpireAt int64 // unix ms, 0 = none
	NX, XX   bool
	KeepTTL  bool
}

// Set returns false when NX/XX prevented the write.
func (s *Store) Set(key string, val []byte, o SetOpts) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.get(key)
	if (o.NX && old != nil) || (o.XX && old == nil) {
		return false
	}
	e := &entry{kind: KindString, str: val, expireAt: o.ExpireAt}
	if o.KeepTTL && old != nil {
		e.expireAt = old.expireAt
	}
	s.data[key] = e
	if e.expireAt != 0 {
		s.expiring[key] = struct{}{}
	} else {
		delete(s.expiring, key)
	}
	return true
}

func (s *Store) Get(key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.typed(key, KindString)
	if err != nil || e == nil {
		return nil, err
	}
	return e.str, nil
}

func (s *Store) IncrBy(key string, delta int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.typed(key, KindString)
	if err != nil {
		return 0, err
	}
	var cur int64
	if e != nil {
		cur, err = strconv.ParseInt(string(e.str), 10, 64)
		if err != nil {
			return 0, ErrNotInt
		}
	}
	if (delta > 0 && cur > (1<<63-1)-delta) || (delta < 0 && cur < (-1<<63)-delta) {
		return 0, ErrOverflow
	}
	cur += delta
	if e == nil {
		s.data[key] = &entry{kind: KindString, str: []byte(strconv.FormatInt(cur, 10))}
	} else {
		e.str = []byte(strconv.FormatInt(cur, 10)) // keeps the TTL, as Redis does
	}
	return cur, nil
}

func (s *Store) Append(key string, val []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.typed(key, KindString)
	if err != nil {
		return 0, err
	}
	if e == nil {
		s.data[key] = &entry{kind: KindString, str: append([]byte(nil), val...)}
		return len(val), nil
	}
	e.str = append(append([]byte(nil), e.str...), val...)
	return len(e.str), nil
}

// ------------------------------------------------------------------ lists

func (s *Store) Push(key string, left bool, vals ...[]byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.typed(key, KindList)
	if err != nil {
		return 0, err
	}
	if e == nil {
		e = &entry{kind: KindList, list: &deque{}}
		s.data[key] = e
	}
	for _, v := range vals {
		if left {
			e.list.PushFront(v)
		} else {
			e.list.PushBack(v)
		}
	}
	return e.list.Len(), nil
}

func (s *Store) Pop(key string, left bool) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.typed(key, KindList)
	if err != nil || e == nil {
		return nil, err
	}
	var v []byte
	if left {
		v = e.list.PopFront()
	} else {
		v = e.list.PopBack()
	}
	if e.list.Len() == 0 {
		s.del(key) // empty aggregates disappear, as in Redis
	}
	return v, nil
}

func (s *Store) LLen(key string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.typed(key, KindList)
	if err != nil || e == nil {
		return 0, err
	}
	return e.list.Len(), nil
}

// LRange supports negative indices like Redis (-1 is the last element).
func (s *Store) LRange(key string, start, stop int) ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.typed(key, KindList)
	if err != nil || e == nil {
		return [][]byte{}, err
	}
	n := e.list.Len()
	if start < 0 {
		start += n
	}
	if stop < 0 {
		stop += n
	}
	if start < 0 {
		start = 0
	}
	if stop >= n {
		stop = n - 1
	}
	if start > stop || start >= n {
		return [][]byte{}, nil
	}
	out := make([][]byte, 0, stop-start+1)
	for i := start; i <= stop; i++ {
		out = append(out, e.list.At(i))
	}
	return out, nil
}

// ----------------------------------------------------------------- hashes

func (s *Store) HSet(key string, pairs ...[]byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.typed(key, KindHash)
	if err != nil {
		return 0, err
	}
	if e == nil {
		e = &entry{kind: KindHash, hash: make(map[string][]byte)}
		s.data[key] = e
	}
	added := 0
	for i := 0; i+1 < len(pairs); i += 2 {
		f := string(pairs[i])
		if _, ok := e.hash[f]; !ok {
			added++
		}
		e.hash[f] = pairs[i+1]
	}
	return added, nil
}

func (s *Store) HGet(key, field string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.typed(key, KindHash)
	if err != nil || e == nil {
		return nil, err
	}
	return e.hash[field], nil
}

func (s *Store) HDel(key string, fields ...string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.typed(key, KindHash)
	if err != nil || e == nil {
		return 0, err
	}
	n := 0
	for _, f := range fields {
		if _, ok := e.hash[f]; ok {
			delete(e.hash, f)
			n++
		}
	}
	if len(e.hash) == 0 {
		s.del(key)
	}
	return n, nil
}

// HGetAll returns field/value pairs sorted by field for deterministic output.
func (s *Store) HGetAll(key string) ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.typed(key, KindHash)
	if err != nil || e == nil {
		return [][]byte{}, err
	}
	fields := make([]string, 0, len(e.hash))
	for f := range e.hash {
		fields = append(fields, f)
	}
	sort.Strings(fields)
	out := make([][]byte, 0, 2*len(fields))
	for _, f := range fields {
		out = append(out, []byte(f), e.hash[f])
	}
	return out, nil
}

func (s *Store) HLen(key string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.typed(key, KindHash)
	if err != nil || e == nil {
		return 0, err
	}
	return len(e.hash), nil
}

// ------------------------------------------------------------------- sets

func (s *Store) SAdd(key string, members ...[]byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.typed(key, KindSet)
	if err != nil {
		return 0, err
	}
	if e == nil {
		e = &entry{kind: KindSet, set: make(map[string]struct{})}
		s.data[key] = e
	}
	n := 0
	for _, m := range members {
		if _, ok := e.set[string(m)]; !ok {
			e.set[string(m)] = struct{}{}
			n++
		}
	}
	return n, nil
}

func (s *Store) SRem(key string, members ...[]byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.typed(key, KindSet)
	if err != nil || e == nil {
		return 0, err
	}
	n := 0
	for _, m := range members {
		if _, ok := e.set[string(m)]; ok {
			delete(e.set, string(m))
			n++
		}
	}
	if len(e.set) == 0 {
		s.del(key)
	}
	return n, nil
}

func (s *Store) SMembers(key string) ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.typed(key, KindSet)
	if err != nil || e == nil {
		return [][]byte{}, err
	}
	ms := make([]string, 0, len(e.set))
	for m := range e.set {
		ms = append(ms, m)
	}
	sort.Strings(ms)
	out := make([][]byte, len(ms))
	for i, m := range ms {
		out[i] = []byte(m)
	}
	return out, nil
}

func (s *Store) SIsMember(key string, member []byte) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.typed(key, KindSet)
	if err != nil || e == nil {
		return false, err
	}
	_, ok := e.set[string(member)]
	return ok, nil
}

func (s *Store) SCard(key string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, err := s.typed(key, KindSet)
	if err != nil || e == nil {
		return 0, err
	}
	return len(e.set), nil
}
