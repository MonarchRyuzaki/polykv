// Package server implements PolyKV's wire-compatible RESP v2 TCP server
// decoupled cleanly behind engine.Engine and its optional capability interfaces.
package server

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/MonarchRyuzaki/polykv/engine"
	"github.com/MonarchRyuzaki/polykv/internal/resp"
)

// Server coordinates incoming TCP connections and dispatches RESP commands to any engine.Engine.
type Server struct {
	eng      engine.Engine
	addr     string
	listener net.Listener
	ready    chan struct{}
	mu       sync.Mutex
	isClosed bool
	wg       sync.WaitGroup
}

type queuedCmd struct {
	op   string
	args [][]byte
}

// NewServer constructs a RESP v2 server backed by eng.
func NewServer(eng engine.Engine, addr string) *Server {
	return &Server{
		eng:   eng,
		addr:  addr,
		ready: make(chan struct{}),
	}
}

// Ready returns a channel closed once the server begins listening on its socket.
func (s *Server) Ready() <-chan struct{} {
	return s.ready
}

// Start opens the TCP listener and serves client connections until Stop is called.
func (s *Server) Start() error {
	l, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}

	s.mu.Lock()
	s.listener = l
	close(s.ready)
	s.mu.Unlock()

	log.Printf("PolyKV (%s) RESP server listening on %s", s.eng.Name(), l.Addr().String())

	for {
		conn, err := l.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.isClosed
			s.mu.Unlock()
			if closed {
				return nil
			}
			log.Printf("Accept error: %v", err)
			continue
		}

		s.wg.Add(1)
		go s.handleConnection(conn)
	}
}

// Stop gracefully closes the listener, waits for active clients, and closes the engine.
func (s *Server) Stop() error {
	s.mu.Lock()
	if s.isClosed {
		s.mu.Unlock()
		return nil
	}
	s.isClosed = true
	l := s.listener
	s.mu.Unlock()

	var err error
	if l != nil {
		err = l.Close()
	}

	s.wg.Wait()

	if engErr := s.eng.Close(); engErr != nil && err == nil {
		err = engErr
	}
	return err
}

// Addr returns the bound network address, or nil if not listening yet.
func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil {
		return s.listener.Addr()
	}
	return nil
}

func (s *Server) handleConnection(conn net.Conn) {
	reader := resp.NewReader(conn)
	bufWriter := bufio.NewWriter(conn)
	writer := resp.NewWriter(bufWriter)

	var (
		inMulti  bool
		queued   []queuedCmd
		activeTx engine.Tx
		batchOps []engine.BatchOp
		cmdBuf   [16]byte
	)

	defer func() {
		if activeTx != nil {
			_ = activeTx.Rollback()
		}
		_ = conn.Close()
		s.wg.Done()
	}()

	for {
		cmd, err := reader.ReadCommand()
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
				return
			}
			_ = writer.WriteError(err.Error())
			_ = bufWriter.Flush()
			return
		}
		if len(cmd) == 0 {
			continue
		}

		op := string(upperASCII(cmd[0], &cmdBuf))

		if inMulti {
			switch op {
			case "MULTI":
				_ = writer.WriteError("MULTI calls can not be nested")
			case "DISCARD":
				inMulti = false
				queued = queued[:0]
				_ = writer.WriteSimpleString("OK")
			case "EXEC":
				inMulti = false
				toRun := queued
				queued = queued[:0]
				s.execMulti(toRun, writer)
			case "QUIT":
				_ = writer.WriteSimpleString("OK")
				_ = bufWriter.Flush()
				return
			case "BEGIN", "COMMIT", "ROLLBACK":
				_ = writer.WriteError(fmt.Sprintf("%s cannot be mixed with MULTI", op))
			default:
				if q, errMsg := validateAndCloneQueueCmd(op, cmd); errMsg != "" {
					_ = writer.WriteError(errMsg)
				} else {
					queued = append(queued, q)
					_ = writer.WriteSimpleString("QUEUED")
				}
			}

			if err := bufWriter.Flush(); err != nil {
				return
			}
			continue
		}

		switch op {
		case "PING":
			s.handlePing(cmd, writer)

		case "MULTI":
			if activeTx != nil {
				_ = writer.WriteError("cannot start MULTI inside an active BEGIN transaction")
			} else {
				inMulti = true
				queued = queued[:0]
				_ = writer.WriteSimpleString("OK")
			}

		case "EXEC":
			_ = writer.WriteError("EXEC without MULTI")

		case "DISCARD":
			_ = writer.WriteError("DISCARD without MULTI")

		case "BEGIN":
			if activeTx != nil {
				_ = writer.WriteError("BEGIN calls can not be nested")
			} else if txEng, ok := s.eng.(engine.Transactional); !ok {
				_ = writer.WriteError(fmt.Sprintf("transactions not supported by engine '%s'", s.eng.Name()))
			} else if tx, err := txEng.Begin(); err != nil {
				_ = writer.WriteError(err.Error())
			} else {
				activeTx = tx
				_ = writer.WriteSimpleString("OK")
			}

		case "COMMIT":
			if activeTx == nil {
				_ = writer.WriteError("COMMIT without BEGIN")
			} else {
				err := activeTx.Commit()
				activeTx = nil
				if err != nil {
					_ = writer.WriteError(err.Error())
				} else {
					_ = writer.WriteSimpleString("OK")
				}
			}

		case "ROLLBACK":
			if activeTx == nil {
				_ = writer.WriteError("ROLLBACK without BEGIN")
			} else {
				err := activeTx.Rollback()
				activeTx = nil
				if err != nil {
					_ = writer.WriteError(err.Error())
				} else {
					_ = writer.WriteSimpleString("OK")
				}
			}

		case "SET":
			if len(cmd) != 3 {
				_ = writer.WriteError("wrong number of arguments for 'set' command")
			} else {
				var err error
				if activeTx != nil {
					err = activeTx.Put(cmd[1], cmd[2])
					if errors.Is(err, engine.ErrWriteConflict) {
						activeTx = nil
					}
				} else {
					err = s.eng.Put(cmd[1], cmd[2])
				}
				if err != nil {
					_ = writer.WriteError(err.Error())
				} else {
					_ = writer.WriteSimpleString("OK")
				}
			}

		case "MSET":
			if len(cmd) < 3 || (len(cmd)-1)%2 != 0 {
				_ = writer.WriteError("wrong number of arguments for 'mset' command")
			} else if activeTx != nil {
				var err error
				for i := 1; i < len(cmd); i += 2 {
					if err = activeTx.Put(cmd[i], cmd[i+1]); err != nil {
						if errors.Is(err, engine.ErrWriteConflict) {
							activeTx = nil
						}
						break
					}
				}
				if err != nil {
					_ = writer.WriteError(err.Error())
				} else {
					_ = writer.WriteSimpleString("OK")
				}
			} else {
				batchOps = batchOps[:0]
				for i := 1; i < len(cmd); i += 2 {
					batchOps = append(batchOps, engine.BatchOp{
						Key:   cmd[i],
						Value: cmd[i+1],
					})
				}
				if err := s.eng.ApplyBatch(batchOps); err != nil {
					_ = writer.WriteError(err.Error())
				} else {
					_ = writer.WriteSimpleString("OK")
				}
			}

		case "GET":
			if len(cmd) != 2 {
				_ = writer.WriteError("wrong number of arguments for 'get' command")
			} else {
				var (
					val []byte
					err error
				)
				if activeTx != nil {
					val, err = activeTx.Get(cmd[1])
				} else {
					val, err = s.eng.Get(cmd[1])
				}
				if err != nil {
					if errors.Is(err, engine.ErrKeyNotFound) {
						_ = writer.WriteNull()
					} else {
						_ = writer.WriteError(err.Error())
					}
				} else {
					_ = writer.WriteBulkString(val)
				}
			}

		case "DEL":
			if len(cmd) < 2 {
				_ = writer.WriteError("wrong number of arguments for 'del' command")
			} else {
				var deleted int64
				var fatalErr error
				for _, key := range cmd[1:] {
					var err error
					if activeTx != nil {
						err = activeTx.Delete(key)
						if errors.Is(err, engine.ErrWriteConflict) {
							activeTx = nil
							fatalErr = err
							break
						}
					} else {
						err = s.eng.Delete(key)
					}
					if err == nil {
						deleted++
					} else if !errors.Is(err, engine.ErrKeyNotFound) {
						fatalErr = err
						break
					}
				}
				if fatalErr != nil {
					_ = writer.WriteError(fatalErr.Error())
				} else {
					_ = writer.WriteInteger(deleted)
				}
			}

		case "KEYS":
			s.handleKeys(cmd, writer)

		case "COMPACT":
			if len(cmd) != 1 {
				_ = writer.WriteError("wrong number of arguments for 'compact' command")
			} else if comp, ok := s.eng.(engine.Compactor); !ok {
				_ = writer.WriteError(fmt.Sprintf("compaction not supported by engine '%s'", s.eng.Name()))
			} else if err := comp.Compact(); err != nil {
				_ = writer.WriteError(err.Error())
			} else {
				_ = writer.WriteSimpleString("OK")
			}

		case "ENGINE":
			_ = writer.WriteBulkString([]byte(s.eng.Name()))

		case "INFO":
			_ = writer.WriteBulkString([]byte(s.formatInfo()))

		case "COMMAND":
			_ = writer.WriteEmptyArray()

		case "CONFIG":
			if len(cmd) >= 3 && strings.ToUpper(string(cmd[1])) == "GET" {
				_ = writer.WriteArray([][]byte{cmd[2], []byte("")})
			} else {
				_ = writer.WriteEmptyArray()
			}

		case "QUIT":
			_ = writer.WriteSimpleString("OK")
			_ = bufWriter.Flush()
			return

		default:
			_ = writer.WriteError(fmt.Sprintf("unknown command '%s'", strings.ToLower(string(cmd[0]))))
		}

		if err := bufWriter.Flush(); err != nil {
			return
		}
	}
}

func (s *Server) handlePing(cmd [][]byte, writer *resp.Writer) {
	if len(cmd) == 1 {
		_ = writer.WriteSimpleString("PONG")
	} else if len(cmd) == 2 {
		_ = writer.WriteBulkString(cmd[1])
	} else {
		_ = writer.WriteError("wrong number of arguments for 'ping' command")
	}
}

func (s *Server) handleKeys(cmd [][]byte, writer *resp.Writer) {
	kl, ok := s.eng.(engine.KeyLister)
	if !ok {
		_ = writer.WriteError(fmt.Sprintf("KEYS not supported by engine '%s'", s.eng.Name()))
		return
	}

	allKeys, err := kl.Keys()
	if err != nil {
		_ = writer.WriteError(err.Error())
		return
	}

	pattern := "*"
	if len(cmd) >= 2 {
		pattern = string(cmd[1])
	}

	matched := make([][]byte, 0, len(allKeys))
	for _, k := range allKeys {
		if pattern == "*" {
			matched = append(matched, []byte(k))
			continue
		}
		if ok, _ := filepath.Match(pattern, k); ok {
			matched = append(matched, []byte(k))
		}
	}
	_ = writer.WriteArray(matched)
}

func (s *Server) formatInfo() string {
	var caps []string
	if _, ok := s.eng.(engine.KeyLister); ok {
		caps = append(caps, "keys")
	}
	if _, ok := s.eng.(engine.Compactor); ok {
		caps = append(caps, "compact")
	}
	if _, ok := s.eng.(engine.Transactional); ok {
		caps = append(caps, "transactions")
	}
	sort.Strings(caps)
	return fmt.Sprintf("# Engine\r\nengine:%s\r\ncapabilities:%s\r\n", s.eng.Name(), strings.Join(caps, ","))
}

func validateAndCloneQueueCmd(op string, cmd [][]byte) (queuedCmd, string) {
	switch op {
	case "PING":
		if len(cmd) > 2 {
			return queuedCmd{}, "wrong number of arguments for 'ping' command"
		}
	case "SET":
		if len(cmd) != 3 {
			return queuedCmd{}, "wrong number of arguments for 'set' command"
		}
	case "MSET":
		if len(cmd) < 3 || (len(cmd)-1)%2 != 0 {
			return queuedCmd{}, "wrong number of arguments for 'mset' command"
		}
	case "GET":
		if len(cmd) != 2 {
			return queuedCmd{}, "wrong number of arguments for 'get' command"
		}
	case "DEL":
		if len(cmd) < 2 {
			return queuedCmd{}, "wrong number of arguments for 'del' command"
		}
	default:
		return queuedCmd{}, fmt.Sprintf("command '%s' is not supported inside MULTI", strings.ToLower(op))
	}

	args := make([][]byte, len(cmd)-1)
	for i := 1; i < len(cmd); i++ {
		args[i-1] = bytes.Clone(cmd[i])
	}
	return queuedCmd{op: op, args: args}, ""
}

func (s *Server) execMulti(cmds []queuedCmd, writer *resp.Writer) {
	if len(cmds) == 0 {
		_ = writer.WriteEmptyArray()
		return
	}

	// If engine supports full MVCC transactions (e.g. ryudb), execute all queued ops inside one Tx.
	if txEng, ok := s.eng.(engine.Transactional); ok {
		tx, err := txEng.Begin()
		if err != nil {
			_ = writer.WriteError(err.Error())
			return
		}
		defer func() { _ = tx.Rollback() }()

		type multiReply struct {
			kind string // "simple", "bulk", "null", "int", "err"
			str  string
			bulk []byte
			num  int64
		}
		replies := make([]multiReply, 0, len(cmds))

		for _, q := range cmds {
			switch q.op {
			case "PING":
				if len(q.args) == 0 {
					replies = append(replies, multiReply{kind: "simple", str: "PONG"})
				} else {
					replies = append(replies, multiReply{kind: "bulk", bulk: q.args[0]})
				}
			case "SET":
				if err := tx.Put(q.args[0], q.args[1]); err != nil {
					if errors.Is(err, engine.ErrWriteConflict) {
						_ = writer.WriteError(err.Error())
						return
					}
					replies = append(replies, multiReply{kind: "err", str: err.Error()})
				} else {
					replies = append(replies, multiReply{kind: "simple", str: "OK"})
				}
			case "MSET":
				var msetErr error
				for i := 0; i < len(q.args); i += 2 {
					if err := tx.Put(q.args[i], q.args[i+1]); err != nil {
						msetErr = err
						break
					}
				}
				if msetErr != nil {
					if errors.Is(msetErr, engine.ErrWriteConflict) {
						_ = writer.WriteError(msetErr.Error())
						return
					}
					replies = append(replies, multiReply{kind: "err", str: msetErr.Error()})
				} else {
					replies = append(replies, multiReply{kind: "simple", str: "OK"})
				}
			case "GET":
				val, err := tx.Get(q.args[0])
				if err != nil {
					if errors.Is(err, engine.ErrKeyNotFound) {
						replies = append(replies, multiReply{kind: "null"})
					} else {
						replies = append(replies, multiReply{kind: "err", str: err.Error()})
					}
				} else {
					replies = append(replies, multiReply{kind: "bulk", bulk: val})
				}
			case "DEL":
				var deleted int64
				var delErr error
				for _, k := range q.args {
					err := tx.Delete(k)
					if err == nil {
						deleted++
					} else if !errors.Is(err, engine.ErrKeyNotFound) {
						delErr = err
						break
					}
				}
				if delErr != nil {
					if errors.Is(delErr, engine.ErrWriteConflict) {
						_ = writer.WriteError(delErr.Error())
						return
					}
					replies = append(replies, multiReply{kind: "err", str: delErr.Error()})
				} else {
					replies = append(replies, multiReply{kind: "int", num: deleted})
				}
			}
		}

		if err := tx.Commit(); err != nil {
			_ = writer.WriteError(err.Error())
			return
		}

		_ = writer.WriteArrayHeader(len(replies))
		for _, r := range replies {
			switch r.kind {
			case "simple":
				_ = writer.WriteSimpleString(r.str)
			case "bulk":
				_ = writer.WriteBulkString(r.bulk)
			case "null":
				_ = writer.WriteNull()
			case "int":
				_ = writer.WriteInteger(r.num)
			case "err":
				_ = writer.WriteError(r.str)
			}
		}
		return
	}

	// Non-transactional fallback (e.g. Bitcask): batch pure SET/MSET queues atomically via ApplyBatch;
	// otherwise execute queued ops in order against the Engine.
	if ops, pureWrites := tryBuildPureWriteBatch(cmds); pureWrites {
		if err := s.eng.ApplyBatch(ops); err != nil {
			_ = writer.WriteError(err.Error())
			return
		}
		_ = writer.WriteArrayHeader(len(cmds))
		for range cmds {
			_ = writer.WriteSimpleString("OK")
		}
		return
	}

	_ = writer.WriteArrayHeader(len(cmds))
	for _, q := range cmds {
		switch q.op {
		case "PING":
			if len(q.args) == 0 {
				_ = writer.WriteSimpleString("PONG")
			} else {
				_ = writer.WriteBulkString(q.args[0])
			}
		case "SET":
			if err := s.eng.Put(q.args[0], q.args[1]); err != nil {
				_ = writer.WriteError(err.Error())
			} else {
				_ = writer.WriteSimpleString("OK")
			}
		case "MSET":
			ops := make([]engine.BatchOp, 0, len(q.args)/2)
			for i := 0; i < len(q.args); i += 2 {
				ops = append(ops, engine.BatchOp{Key: q.args[i], Value: q.args[i+1]})
			}
			if err := s.eng.ApplyBatch(ops); err != nil {
				_ = writer.WriteError(err.Error())
			} else {
				_ = writer.WriteSimpleString("OK")
			}
		case "GET":
			val, err := s.eng.Get(q.args[0])
			if err != nil {
				if errors.Is(err, engine.ErrKeyNotFound) {
					_ = writer.WriteNull()
				} else {
					_ = writer.WriteError(err.Error())
				}
			} else {
				_ = writer.WriteBulkString(val)
			}
		case "DEL":
			var deleted int64
			var delErr error
			for _, k := range q.args {
				err := s.eng.Delete(k)
				if err == nil {
					deleted++
				} else if !errors.Is(err, engine.ErrKeyNotFound) {
					delErr = err
					break
				}
			}
			if delErr != nil {
				_ = writer.WriteError(delErr.Error())
			} else {
				_ = writer.WriteInteger(deleted)
			}
		}
	}
}

func tryBuildPureWriteBatch(cmds []queuedCmd) ([]engine.BatchOp, bool) {
	var ops []engine.BatchOp
	for _, q := range cmds {
		switch q.op {
		case "SET":
			ops = append(ops, engine.BatchOp{Key: q.args[0], Value: q.args[1]})
		case "MSET":
			for i := 0; i < len(q.args); i += 2 {
				ops = append(ops, engine.BatchOp{Key: q.args[i], Value: q.args[i+1]})
			}
		default:
			return nil, false
		}
	}
	return ops, true
}

func upperASCII(raw []byte, scratch *[16]byte) []byte {
	if len(raw) > len(scratch) {
		return bytes.ToUpper(raw)
	}
	for i, c := range raw {
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		scratch[i] = c
	}
	return scratch[:len(raw)]
}
