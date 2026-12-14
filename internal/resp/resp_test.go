package resp

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

func TestReadMultibulkAndInline(t *testing.T) {
	in := "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$12\r\nhello\r\nworld\r\nPING\r\nset  a   b\r\n"
	r := NewReader(strings.NewReader(in))
	args, err := r.ReadCommand()
	if err != nil {
		t.Fatal(err)
	}
	if len(args) != 3 || string(args[2]) != "hello\r\nworld" { // binary-safe: CRLF inside a value
		t.Fatalf("got %q", args)
	}
	for _, want := range []string{"PING", "set a b"} {
		args, err = r.ReadCommand()
		if err != nil {
			t.Fatal(err)
		}
		got := string(bytes.Join(args, []byte(" ")))
		if got != want {
			t.Fatalf("inline: got %q want %q", got, want)
		}
	}
}

func TestProtocolErrors(t *testing.T) {
	for _, in := range []string{
		"*1\r\n:5\r\n",          // element is not a bulk string
		"*1\r\n$3\r\nabcde\r\n", // bulk longer than declared
		"*-5\r\n",               // negative length
		"*x\r\n",                // not a number
		"PING\n",                // missing CR
	} {
		_, err := NewReader(strings.NewReader(in)).ReadCommand()
		if !errors.Is(err, ErrProtocol) {
			t.Errorf("%q: expected protocol error, got %v", in, err)
		}
	}
}

func TestWriterAndEncode(t *testing.T) {
	var b bytes.Buffer
	w := NewWriter(&b)
	w.Simple("OK")
	w.Error("ERR boom")
	w.Int(-42)
	w.BulkString("hi")
	w.Null()
	w.BulkArray([][]byte{[]byte("a"), nil})
	w.Flush()
	want := "+OK\r\n-ERR boom\r\n:-42\r\n$2\r\nhi\r\n$-1\r\n*2\r\n$1\r\na\r\n$-1\r\n"
	if b.String() != want {
		t.Fatalf("got %q", b.String())
	}
	enc := Encode([]byte("GET"), []byte("k"))
	args, err := NewReader(bytes.NewReader(enc)).ReadCommand()
	if err != nil || string(args[0]) != "GET" || string(args[1]) != "k" {
		t.Fatalf("round trip failed: %q %v", args, err)
	}
}
