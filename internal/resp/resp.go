// Package resp implements the Redis Serialization Protocol (RESP2).
//
// Clients send commands as arrays of bulk strings:
//
//	*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n
//
// Plain "inline" commands (SET key value\r\n), as typed into telnet, are also accepted.
package resp

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Limits protect the server from malicious or broken clients.
const (
	MaxBulkLen   = 512 << 20 // 512 MB, same as Redis
	MaxArrayLen  = 1 << 20
	MaxInlineLen = 64 << 10
)

var ErrProtocol = errors.New("protocol error")

// Reader parses client commands.
type Reader struct {
	r *bufio.Reader
}

func NewReader(r io.Reader) *Reader { return &Reader{r: bufio.NewReaderSize(r, 16<<10)} }

// Buffered reports how many bytes are already buffered (used to batch pipelined replies).
func (r *Reader) Buffered() int { return r.r.Buffered() }

func (r *Reader) readLine() ([]byte, error) {
	line, err := r.r.ReadSlice('\n')
	if err == bufio.ErrBufferFull {
		return nil, fmt.Errorf("%w: line too long", ErrProtocol)
	}
	if err != nil {
		return nil, err
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return nil, fmt.Errorf("%w: expected CRLF", ErrProtocol)
	}
	return line[:len(line)-2], nil
}

func parseInt(b []byte) (int, error) {
	n, err := strconv.Atoi(string(b))
	if err != nil {
		return 0, fmt.Errorf("%w: invalid length %q", ErrProtocol, b)
	}
	return n, nil
}

// ReadCommand returns the next command as a slice of arguments.
func (r *Reader) ReadCommand() ([][]byte, error) {
	line, err := r.readLine()
	if err != nil {
		return nil, err
	}
	if len(line) == 0 {
		return [][]byte{}, nil
	}
	if line[0] != '*' {
		if len(line) > MaxInlineLen {
			return nil, fmt.Errorf("%w: inline command too long", ErrProtocol)
		}
		fields := strings.Fields(string(line))
		args := make([][]byte, len(fields))
		for i, f := range fields {
			args[i] = []byte(f)
		}
		return args, nil
	}
	n, err := parseInt(line[1:])
	if err != nil {
		return nil, err
	}
	if n < 0 || n > MaxArrayLen {
		return nil, fmt.Errorf("%w: invalid multibulk length", ErrProtocol)
	}
	args := make([][]byte, n)
	for i := 0; i < n; i++ {
		hdr, err := r.readLine()
		if err != nil {
			return nil, err
		}
		if len(hdr) == 0 || hdr[0] != '$' {
			return nil, fmt.Errorf("%w: expected '$', got %q", ErrProtocol, hdr)
		}
		size, err := parseInt(hdr[1:])
		if err != nil {
			return nil, err
		}
		if size < 0 || size > MaxBulkLen {
			return nil, fmt.Errorf("%w: invalid bulk length", ErrProtocol)
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r.r, buf); err != nil {
			return nil, err
		}
		if buf[size] != '\r' || buf[size+1] != '\n' {
			return nil, fmt.Errorf("%w: bulk string not terminated by CRLF", ErrProtocol)
		}
		args[i] = buf[:size]
	}
	return args, nil
}

// Writer encodes replies. Call Flush to send them.
type Writer struct {
	w *bufio.Writer
}

func NewWriter(w io.Writer) *Writer { return &Writer{w: bufio.NewWriterSize(w, 16<<10)} }

func (w *Writer) Flush() error { return w.w.Flush() }

func (w *Writer) Simple(s string) {
	w.w.WriteByte('+')
	w.w.WriteString(s)
	w.w.WriteString("\r\n")
}

func (w *Writer) Error(s string) {
	w.w.WriteByte('-')
	w.w.WriteString(s)
	w.w.WriteString("\r\n")
}

func (w *Writer) Int(n int64) {
	w.w.WriteByte(':')
	w.w.WriteString(strconv.FormatInt(n, 10))
	w.w.WriteString("\r\n")
}

func (w *Writer) Bulk(b []byte) {
	w.w.WriteByte('$')
	w.w.WriteString(strconv.Itoa(len(b)))
	w.w.WriteString("\r\n")
	w.w.Write(b)
	w.w.WriteString("\r\n")
}

func (w *Writer) BulkString(s string) { w.Bulk([]byte(s)) }

// Null writes a null bulk string ($-1), Redis's "no value".
func (w *Writer) Null() { w.w.WriteString("$-1\r\n") }

func (w *Writer) ArrayHeader(n int) {
	w.w.WriteByte('*')
	w.w.WriteString(strconv.Itoa(n))
	w.w.WriteString("\r\n")
}

// BulkArray writes an array of bulk strings; nil elements become null bulks.
func (w *Writer) BulkArray(items [][]byte) {
	w.ArrayHeader(len(items))
	for _, it := range items {
		if it == nil {
			w.Null()
		} else {
			w.Bulk(it)
		}
	}
}

// Encode serialises a command the way a client would (used by the AOF).
func Encode(args ...[]byte) []byte {
	out := make([]byte, 0, 64)
	out = append(out, '*')
	out = strconv.AppendInt(out, int64(len(args)), 10)
	out = append(out, '\r', '\n')
	for _, a := range args {
		out = append(out, '$')
		out = strconv.AppendInt(out, int64(len(a)), 10)
		out = append(out, '\r', '\n')
		out = append(out, a...)
		out = append(out, '\r', '\n')
	}
	return out
}
