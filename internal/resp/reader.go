package resp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
)

var (
	// ErrInvalidProtocol is returned when a malformed RESP payload is encountered.
	ErrInvalidProtocol = errors.New("invalid RESP protocol")
)

const maxRetainedPayloadCap = 64 * 1024

type argSpan struct {
	start int
	end   int
}

// Reader parses incoming commands formatted as RESP arrays or inline strings,
// reusing internal buffers across commands on the same connection.
// Slices returned by ReadCommand remain valid until the next ReadCommand call.
type Reader struct {
	rd         *bufio.Reader
	args       [][]byte
	argSpans   []argSpan
	payloadBuf []byte
}

// NewReader wraps an io.Reader in a RESP Reader.
func NewReader(r io.Reader) *Reader {
	return &Reader{
		rd: bufio.NewReader(r),
	}
}

// Reset rebinds the Reader to a new underlying io.Reader while keeping reusable buffers.
func (r *Reader) Reset(rd io.Reader) {
	r.rd.Reset(rd)
	r.args = r.args[:0]
	r.argSpans = r.argSpans[:0]
	r.payloadBuf = r.payloadBuf[:0]
}

// ReadCommand parses the next incoming command and returns its tokens (e.g. ["SET", "key", "val"]).
// Supports both RESP Array-of-Bulk-Strings (from redis-cli) and inline commands (from telnet/nc).
func (r *Reader) ReadCommand() ([][]byte, error) {
	firstByte, err := r.rd.Peek(1)
	if err != nil {
		return nil, err
	}

	if firstByte[0] == '*' {
		return r.readArray()
	}

	return r.readInline()
}

func (r *Reader) readArray() ([][]byte, error) {
	line, err := r.readLineSlice()
	if err != nil {
		return nil, err
	}

	if len(line) < 2 || line[0] != '*' {
		return nil, ErrInvalidProtocol
	}

	count, ok := parseNonNegInt(line[1:])
	if !ok {
		return nil, ErrInvalidProtocol
	}

	if cap(r.payloadBuf) > maxRetainedPayloadCap {
		r.payloadBuf = nil
	} else {
		r.payloadBuf = r.payloadBuf[:0]
	}
	r.argSpans = r.argSpans[:0]

	offset := 0
	for i := 0; i < count; i++ {
		bulkLine, err := r.readLineSlice()
		if err != nil {
			return nil, err
		}

		if len(bulkLine) < 2 || bulkLine[0] != '$' {
			return nil, ErrInvalidProtocol
		}

		bulkLen, ok := parseNonNegInt(bulkLine[1:])
		if !ok {
			return nil, ErrInvalidProtocol
		}

		need := offset + bulkLen + 2
		if cap(r.payloadBuf) < need {
			newCap := cap(r.payloadBuf) * 2
			if newCap < need {
				newCap = need
			}
			grown := make([]byte, offset, newCap)
			copy(grown, r.payloadBuf[:offset])
			r.payloadBuf = grown
		}
		buf := r.payloadBuf[offset:need]
		if _, err := io.ReadFull(r.rd, buf); err != nil {
			return nil, err
		}

		if buf[bulkLen] != '\r' || buf[bulkLen+1] != '\n' {
			return nil, fmt.Errorf("%w: missing CRLF terminator", ErrInvalidProtocol)
		}

		r.argSpans = append(r.argSpans, argSpan{start: offset, end: offset + bulkLen})
		offset = need
		r.payloadBuf = r.payloadBuf[:offset]
	}

	r.args = r.args[:0]
	for _, sp := range r.argSpans {
		r.args = append(r.args, r.payloadBuf[sp.start:sp.end])
	}
	return r.args, nil
}

func (r *Reader) readInline() ([][]byte, error) {
	line, err := r.readLineSlice()
	if err != nil {
		return nil, err
	}

	fields := bytes.Fields(line)
	if len(fields) == 0 {
		return r.ReadCommand()
	}

	return fields, nil
}

func (r *Reader) readLineSlice() ([]byte, error) {
	line, err := r.rd.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		rest, err2 := r.rd.ReadBytes('\n')
		if err2 != nil {
			return nil, err2
		}
		line = append(append([]byte(nil), line...), rest...)
	} else if err != nil {
		return nil, err
	}

	n := len(line)
	if n >= 2 && line[n-2] == '\r' && line[n-1] == '\n' {
		return line[:n-2], nil
	}
	if n >= 1 && line[n-1] == '\n' {
		return line[:n-1], nil
	}

	return line, nil
}

func parseNonNegInt(b []byte) (int, bool) {
	if len(b) == 0 {
		return 0, false
	}
	n := 0
	for _, ch := range b {
		if ch < '0' || ch > '9' {
			return 0, false
		}
		n = n*10 + int(ch-'0')
	}
	return n, true
}
