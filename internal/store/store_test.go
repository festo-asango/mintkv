package store

import (
	"errors"
	"fmt"
	"testing"
)

func newWithClock() (*Store, *int64) {
	s := New()
	now := int64(1_000_000)
	s.SetClock(func() int64 { return now })
	return s, &now
}

func TestStringsAndCounters(t *testing.T) {
	s, _ := newWithClock()
	s.Set("k", []byte("v"), SetOpts{})
	if v, _ := s.Get("k"); string(v) != "v" {
		t.Fatalf("got %q", v)
	}
	if s.Set("k", []byte("x"), SetOpts{NX: true}) {
		t.Fatal("NX should not overwrite")
	}
	if s.Set("missing", []byte("x"), SetOpts{XX: true}) {
		t.Fatal("XX should not create")
	}
	if n, _ := s.IncrBy("c", 5); n != 5 {
		t.Fatalf("incr: %d", n)
	}
	if _, err := s.IncrBy("k", 1); !errors.Is(err, ErrNotInt) {
		t.Fatalf("expected ErrNotInt, got %v", err)
	}
	s.Set("big", []byte("9223372036854775807"), SetOpts{})
	if _, err := s.IncrBy("big", 1); !errors.Is(err, ErrOverflow) {
		t.Fatalf("expected overflow, got %v", err)
	}
	if n, _ := s.Append("k", []byte("yz")); n != 3 {
		t.Fatalf("append len %d", n)
	}
}

func TestWrongType(t *testing.T) {
	s, _ := newWithClock()
	s.Push("l", false, []byte("a"))
	if _, err := s.Get("l"); !errors.Is(err, ErrWrongType) {
		t.Fatal("GET on a list should be WRONGTYPE")
	}
	if _, err := s.HSet("l", []byte("f"), []byte("v")); !errors.Is(err, ErrWrongType) {
		t.Fatal("HSET on a list should be WRONGTYPE")
	}
	if s.Type("l") != "list" || s.Type("nope") != "none" {
		t.Fatal("TYPE")
	}
}

func TestLazyExpiry(t *testing.T) {
	s, now := newWithClock()
	s.Set("k", []byte("v"), SetOpts{ExpireAt: *now + 100})
	if s.PTTL("k") != 100 {
		t.Fatalf("pttl %d", s.PTTL("k"))
	}
	*now += 99
	if v, _ := s.Get("k"); v == nil {
		t.Fatal("expired too early")
	}
	*now += 1
	if v, _ := s.Get("k"); v != nil {
		t.Fatal("should have expired")
	}
	if s.PTTL("k") != -2 || s.Len() != 0 {
		t.Fatal("expired key should be gone")
	}
}

func TestPersistAndKeepTTL(t *testing.T) {
	s, now := newWithClock()
	s.Set("k", []byte("v"), SetOpts{ExpireAt: *now + 50})
	s.Set("k", []byte("w"), SetOpts{KeepTTL: true})
	if s.PTTL("k") != 50 {
		t.Fatal("KEEPTTL lost the TTL")
	}
	s.Set("k", []byte("x"), SetOpts{})
	if s.PTTL("k") != -1 {
		t.Fatal("plain SET should clear the TTL")
	}
	s.ExpireAt("k", *now+10)
	if !s.Persist("k") || s.PTTL("k") != -1 {
		t.Fatal("PERSIST")
	}
}

func TestActiveExpirySweep(t *testing.T) {
	s, now := newWithClock()
	for i := 0; i < 1000; i++ {
		s.Set(fmt.Sprint("tmp", i), []byte("v"), SetOpts{ExpireAt: *now + 10})
	}
	for i := 0; i < 100; i++ {
		s.Set(fmt.Sprint("keep", i), []byte("v"), SetOpts{})
	}
	*now += 11
	removed := s.SweepExpired()
	if removed != 1000 || s.Len() != 100 {
		t.Fatalf("sweep removed %d, %d left", removed, s.Len())
	}
}

func TestListsUseNegativeIndices(t *testing.T) {
	s, _ := newWithClock()
	s.Push("l", false, []byte("b"), []byte("c"))
	s.Push("l", true, []byte("a"))
	got, _ := s.LRange("l", 0, -1)
	if fmt.Sprintf("%s", got) != "[a b c]" {
		t.Fatalf("lrange: %s", got)
	}
	got, _ = s.LRange("l", -2, -1)
	if fmt.Sprintf("%s", got) != "[b c]" {
		t.Fatalf("lrange negative: %s", got)
	}
	got, _ = s.LRange("l", 5, 10)
	if len(got) != 0 {
		t.Fatal("out of range should be empty")
	}
	if v, _ := s.Pop("l", false); string(v) != "c" {
		t.Fatal("rpop")
	}
	s.Pop("l", true)
	s.Pop("l", true)
	if s.Exists("l") != 0 {
		t.Fatal("empty list should be deleted")
	}
}

func TestDequeMatchesSliceModel(t *testing.T) {
	var d deque
	var model [][]byte
	for i := 0; i < 5000; i++ {
		v := []byte(fmt.Sprint(i))
		switch i % 5 {
		case 0, 1:
			d.PushFront(v)
			model = append([][]byte{v}, model...)
		case 2:
			d.PushBack(v)
			model = append(model, v)
		case 3:
			if len(model) > 0 {
				if string(d.PopFront()) != string(model[0]) {
					t.Fatal("PopFront mismatch")
				}
				model = model[1:]
			}
		case 4:
			if len(model) > 0 {
				if string(d.PopBack()) != string(model[len(model)-1]) {
					t.Fatal("PopBack mismatch")
				}
				model = model[:len(model)-1]
			}
		}
		if d.Len() != len(model) {
			t.Fatalf("len %d vs %d", d.Len(), len(model))
		}
	}
	for i := range model {
		if string(d.At(i)) != string(model[i]) {
			t.Fatalf("At(%d) mismatch", i)
		}
	}
}

func TestHashesAndSets(t *testing.T) {
	s, _ := newWithClock()
	if n, _ := s.HSet("h", []byte("a"), []byte("1"), []byte("b"), []byte("2")); n != 2 {
		t.Fatal("hset added")
	}
	if n, _ := s.HSet("h", []byte("a"), []byte("9")); n != 0 {
		t.Fatal("updating a field is not an addition")
	}
	all, _ := s.HGetAll("h")
	if fmt.Sprintf("%s", all) != "[a 9 b 2]" {
		t.Fatalf("hgetall %s", all)
	}
	s.SAdd("s", []byte("x"), []byte("y"), []byte("x"))
	if n, _ := s.SCard("s"); n != 2 {
		t.Fatal("set dedup")
	}
	if ok, _ := s.SIsMember("s", []byte("y")); !ok {
		t.Fatal("sismember")
	}
	if got := s.Keys("*"); fmt.Sprint(got) != "[h s]" {
		t.Fatalf("keys %v", got)
	}
	if got := s.Keys("h*"); fmt.Sprint(got) != "[h]" {
		t.Fatalf("keys glob %v", got)
	}
}

func BenchmarkSetGet(b *testing.B) {
	s := New()
	keys := make([]string, 1024)
	for i := range keys {
		keys[i] = fmt.Sprint("key:", i)
	}
	val := []byte("value")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k := keys[i&1023]
		s.Set(k, val, SetOpts{})
		s.Get(k)
	}
}
