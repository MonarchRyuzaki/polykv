package resp

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestReader_ReadArray(t *testing.T) {
	raw := "*3\r\n$3\r\nSET\r\n$4\r\nname\r\n$8\r\nwhiskers\r\n"
	reader := NewReader(bytes.NewReader([]byte(raw)))

	cmd, err := reader.ReadCommand()
	if err != nil {
		t.Fatalf("ReadCommand failed: %v", err)
	}

	if len(cmd) != 3 {
		t.Fatalf("expected 3 arguments, got %d", len(cmd))
	}
	if string(cmd[0]) != "SET" || string(cmd[1]) != "name" || string(cmd[2]) != "whiskers" {
		t.Fatalf("command mismatch: %v", cmd)
	}
}

func TestReader_ReadInline(t *testing.T) {
	raw := "SET age 42\r\n"
	reader := NewReader(bytes.NewReader([]byte(raw)))

	cmd, err := reader.ReadCommand()
	if err != nil {
		t.Fatalf("ReadCommand failed: %v", err)
	}

	if len(cmd) != 3 || string(cmd[0]) != "SET" || string(cmd[1]) != "age" || string(cmd[2]) != "42" {
		t.Fatalf("tokens mismatch: %v", cmd)
	}
}

func TestReader_MalformedProtocol(t *testing.T) {
	raw := "*1\r\n$3\r\nFOOXX"
	reader := NewReader(bytes.NewReader([]byte(raw)))

	if _, err := reader.ReadCommand(); !errors.Is(err, ErrInvalidProtocol) {
		t.Fatalf("expected ErrInvalidProtocol, got %v", err)
	}
}

func TestReader_EOF(t *testing.T) {
	reader := NewReader(bytes.NewReader(nil))
	if _, err := reader.ReadCommand(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF, got %v", err)
	}
}

func TestWriter_Formatting(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)

	_ = w.WriteSimpleString("OK")
	_ = w.WriteError("unknown")
	_ = w.WriteInteger(100)
	_ = w.WriteBulkString([]byte("hello"))
	_ = w.WriteNull()
	_ = w.WriteEmptyArray()
	_ = w.WriteArray([][]byte{[]byte("k1"), []byte("k2")})
	_ = w.WriteArrayHeader(1)
	_ = w.WriteSimpleString("QUEUED")
	_ = w.WriteNullArray()

	expected := "+OK\r\n-ERR unknown\r\n:100\r\n$5\r\nhello\r\n$-1\r\n*0\r\n*2\r\n$2\r\nk1\r\n$2\r\nk2\r\n*1\r\n+QUEUED\r\n*-1\r\n"
	if buf.String() != expected {
		t.Fatalf("formatted output mismatch:\nExpected: %q\nGot:      %q", expected, buf.String())
	}
}
