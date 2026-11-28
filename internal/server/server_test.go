package server

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/MonarchRyuzaki/polykv/engine"
	_ "github.com/MonarchRyuzaki/polykv/engines/bitcask"
	_ "github.com/MonarchRyuzaki/polykv/engines/ryudb"
)

type engineSpec struct {
	name          string
	transactional bool
}

func startTestServer(t *testing.T, engineName string) (*Server, string) {
	t.Helper()
	eng, err := engine.Open(engineName, t.TempDir())
	if err != nil {
		t.Fatalf("engine.Open(%s) failed: %v", engineName, err)
	}

	srv := NewServer(eng, "127.0.0.1:0")
	go func() {
		_ = srv.Start()
	}()
	t.Cleanup(func() {
		_ = srv.Stop()
	})

	select {
	case <-srv.Ready():
	case <-time.After(3 * time.Second):
		t.Fatalf("server(%s) did not become ready in time", engineName)
	}

	return srv, srv.Addr().String()
}

func dialClient(t *testing.T, addr string) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial %s failed: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn, bufio.NewReader(conn)
}

func sendCmd(t *testing.T, conn net.Conn, args ...string) {
	t.Helper()
	var b strings.Builder
	b.WriteString(fmt.Sprintf("*%d\r\n", len(args)))
	for _, a := range args {
		b.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(a), a))
	}
	if _, err := conn.Write([]byte(b.String())); err != nil {
		t.Fatalf("write failed: %v", err)
	}
}

func readLine(t *testing.T, r *bufio.Reader) string {
	t.Helper()
	line, err := r.ReadString('\n')
	if err != nil {
		t.Fatalf("ReadString failed: %v", err)
	}
	return strings.TrimSuffix(line, "\r\n")
}

func TestServer_SwappableEngineContract(t *testing.T) {
	specs := []engineSpec{
		{name: "bitcask", transactional: false},
		{name: "ryudb", transactional: true},
	}

	for _, spec := range specs {
		t.Run(spec.name, func(t *testing.T) {
			_, addr := startTestServer(t, spec.name)
			conn, r := dialClient(t, addr)

			// 1. ENGINE handshake
			sendCmd(t, conn, "ENGINE")
			if got := readLine(t, r); !strings.HasPrefix(got, "$") {
				t.Fatalf("expected bulk string header, got %q", got)
			}
			if name := readLine(t, r); name != spec.name {
				t.Fatalf("expected engine %q, got %q", spec.name, name)
			}

			// 2. PING + SET + GET + DEL
			sendCmd(t, conn, "PING")
			if got := readLine(t, r); got != "+PONG" {
				t.Fatalf("PING: got %q", got)
			}

			sendCmd(t, conn, "SET", "hero", "batman")
			if got := readLine(t, r); got != "+OK" {
				t.Fatalf("SET: got %q", got)
			}

			sendCmd(t, conn, "GET", "hero")
			_ = readLine(t, r)
			if got := readLine(t, r); got != "batman" {
				t.Fatalf("GET hero: got %q", got)
			}

			// 3. MSET + KEYS + COMPACT
			sendCmd(t, conn, "MSET", "k1", "v1", "k2", "v2")
			if got := readLine(t, r); got != "+OK" {
				t.Fatalf("MSET: got %q", got)
			}

			sendCmd(t, conn, "DEL", "hero", "missing")
			if got := readLine(t, r); got != ":1" {
				t.Fatalf("DEL: expected :1, got %q", got)
			}

			sendCmd(t, conn, "KEYS", "k*")
			if got := readLine(t, r); got != "*2" {
				t.Fatalf("KEYS k*: expected *2, got %q", got)
			}
			for i := 0; i < 4; i++ {
				_ = readLine(t, r)
			}

			sendCmd(t, conn, "COMPACT")
			if got := readLine(t, r); got != "+OK" {
				t.Fatalf("COMPACT: got %q", got)
			}

			// 4. Transaction commands strictly require engine.Transactional capability
			if !spec.transactional {
				for _, txCmd := range []string{"MULTI", "EXEC", "DISCARD", "BEGIN", "COMMIT", "ROLLBACK"} {
					sendCmd(t, conn, txCmd)
					if got := readLine(t, r); !strings.HasPrefix(got, "-ERR transactions not supported") {
						t.Fatalf("%s on %s: expected unsupported tx error, got %q", txCmd, spec.name, got)
					}
				}
			} else {
				sendCmd(t, conn, "MULTI")
				if got := readLine(t, r); got != "+OK" {
					t.Fatalf("MULTI: got %q", got)
				}
				sendCmd(t, conn, "SET", "m1", "one")
				if got := readLine(t, r); got != "+QUEUED" {
					t.Fatalf("QUEUED 1: got %q", got)
				}
				sendCmd(t, conn, "GET", "m1")
				if got := readLine(t, r); got != "+QUEUED" {
					t.Fatalf("QUEUED 2: got %q", got)
				}
				sendCmd(t, conn, "DEL", "k2")
				if got := readLine(t, r); got != "+QUEUED" {
					t.Fatalf("QUEUED 3: got %q", got)
				}
				sendCmd(t, conn, "EXEC")
				if got := readLine(t, r); got != "*3" {
					t.Fatalf("EXEC: expected *3, got %q", got)
				}
				if got := readLine(t, r); got != "+OK" {
					t.Fatalf("EXEC[0]: got %q", got)
				}
				if got := readLine(t, r); got != "$3" {
					t.Fatalf("EXEC[1] len: got %q", got)
				}
				if got := readLine(t, r); got != "one" {
					t.Fatalf("EXEC[1] val: got %q", got)
				}
				if got := readLine(t, r); got != ":1" {
					t.Fatalf("EXEC[2]: got %q", got)
				}

				// Interactive BEGIN + ROLLBACK
				sendCmd(t, conn, "BEGIN")
				if got := readLine(t, r); got != "+OK" {
					t.Fatalf("expected +OK on BEGIN, got %q", got)
				}
				sendCmd(t, conn, "SET", "txkey", "temp")
				if got := readLine(t, r); got != "+OK" {
					t.Fatalf("tx SET: got %q", got)
				}
				sendCmd(t, conn, "ROLLBACK")
				if got := readLine(t, r); got != "+OK" {
					t.Fatalf("ROLLBACK: got %q", got)
				}
				sendCmd(t, conn, "GET", "txkey")
				if got := readLine(t, r); got != "$-1" {
					t.Fatalf("expected rolled back txkey to be $-1, got %q", got)
				}
			}
		})
	}
}

func TestServer_RyuDBInteractiveConflict(t *testing.T) {
	_, addr := startTestServer(t, "ryudb")

	c1, r1 := dialClient(t, addr)
	c2, r2 := dialClient(t, addr)

	sendCmd(t, c1, "SET", "acct", "100")
	if got := readLine(t, r1); got != "+OK" {
		t.Fatalf("seed SET: %q", got)
	}

	sendCmd(t, c1, "BEGIN")
	_ = readLine(t, r1)
	sendCmd(t, c2, "BEGIN")
	_ = readLine(t, r2)

	sendCmd(t, c1, "SET", "acct", "200")
	if got := readLine(t, r1); got != "+OK" {
		t.Fatalf("c1 SET: %q", got)
	}

	sendCmd(t, c2, "SET", "acct", "300")
	if got := readLine(t, r2); !strings.Contains(got, "write-write conflict") {
		t.Fatalf("expected write-write conflict for c2, got %q", got)
	}

	// c2 transaction was auto-aborted on conflict, so COMMIT reports without BEGIN
	sendCmd(t, c2, "COMMIT")
	if got := readLine(t, r2); !strings.Contains(got, "without BEGIN") {
		t.Fatalf("expected COMMIT without BEGIN after abort, got %q", got)
	}

	sendCmd(t, c1, "COMMIT")
	if got := readLine(t, r1); got != "+OK" {
		t.Fatalf("c1 COMMIT: %q", got)
	}

	sendCmd(t, c1, "GET", "acct")
	_ = readLine(t, r1)
	if got := readLine(t, r1); got != "200" {
		t.Fatalf("expected acct=200, got %q", got)
	}
}
