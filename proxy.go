package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"golang.org/x/crypto/ssh"
)

const muxMaxFrame = 32 * 1024

const (
	muxOpen byte = iota + 1
	muxData
	muxClose
	muxOpenOK
	muxOpenErr
)

type muxFrame struct {
	typ     byte
	id      uint32
	payload []byte
}
type muxStream struct {
	conn    net.Conn
	writeMu sync.Mutex
}
type muxChannel struct {
	write   io.WriteCloser
	mu      sync.Mutex
	streams map[uint32]*muxStream
	nextID  atomic.Uint32
	done    chan struct{}
	err     error
}
type muxPool struct {
	channels []*muxChannel
	next     atomic.Uint64
	closed   atomic.Bool
}

// runProxy accepts local SOCKS clients and carries their streams over a fixed SSH channel pool.
func runProxy(client *ssh.Client, shellIn io.Writer, input <-chan byte, listenAddr string, port int, remoteBin string, channelCount int, remotePort *atomic.Int64, keepaliveErr <-chan error) error {
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return err
	}
	pool, err := newMuxPool(client, port, remoteBin, channelCount)
	if err != nil {
		_ = ln.Close()
		return err
	}
	defer ln.Close()
	fmt.Printf("\r\nSOCKS5 active at %s using %d SSH channel(s). Press Ctrl+C to stop the server and return to SSH.\r\n", listenAddr, channelCount)
	accepted := make(chan net.Conn)
	acceptErr := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		for {
			c, e := ln.Accept()
			if e != nil {
				select {
				case acceptErr <- e:
				case <-done:
				}
				return
			}
			select {
			case accepted <- c:
			case <-done:
				_ = c.Close()
				return
			}
		}
	}()
	var wg sync.WaitGroup
	var connsMu sync.Mutex
	conns := make(map[net.Conn]struct{})
	stop := func() {
		close(done)
		pool.Close()
		_, _ = shellIn.Write([]byte{3})
		remotePort.Store(0)
		_ = ln.Close()
		connsMu.Lock()
		for c := range conns {
			_ = c.Close()
		}
		connsMu.Unlock()
		wg.Wait()
	}
	for {
		select {
		case b, ok := <-input:
			if !ok || b == 3 {
				stop()
				return nil
			}
		case c := <-accepted:
			connsMu.Lock()
			conns[c] = struct{}{}
			connsMu.Unlock()
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer c.Close()
				defer func() { connsMu.Lock(); delete(conns, c); connsMu.Unlock() }()
				if e := handleSOCKS(c, pool); e != nil {
					log.Printf("SOCKS: %v", e)
				}
			}()
		case e := <-acceptErr:
			stop()
			return e
		case e, ok := <-keepaliveErr:
			if !ok {
				keepaliveErr = nil
				continue
			}
			if e == nil {
				continue
			}
			close(done)
			pool.Close()
			remotePort.Store(0)
			_ = ln.Close()
			connsMu.Lock()
			for c := range conns {
				_ = c.Close()
			}
			connsMu.Unlock()
			wg.Wait()
			return fmt.Errorf("SSH keepalive failed: %w", e)
		}
	}
}

func newMuxPool(client *ssh.Client, port int, remoteBin string, count int) (*muxPool, error) {
	p := &muxPool{}
	for i := 0; i < count; i++ {
		s, err := client.NewSession()
		if err != nil {
			p.Close()
			return nil, fmt.Errorf("open multiplexed SSH channel %d/%d: %w", i+1, count, err)
		}
		in, err := s.StdinPipe()
		if err != nil {
			_ = s.Close()
			p.Close()
			return nil, err
		}
		out, err := s.StdoutPipe()
		if err != nil {
			_ = s.Close()
			p.Close()
			return nil, err
		}
		s.Stderr = os.Stderr
		if err = s.Start(shellQuote(remoteBin) + " mux-server " + strconv.Itoa(port)); err != nil {
			_ = s.Close()
			p.Close()
			return nil, fmt.Errorf("start remote multiplex bridge: %w", err)
		}
		ch := &muxChannel{write: in, streams: make(map[uint32]*muxStream), done: make(chan struct{})}
		p.channels = append(p.channels, ch)
		go ch.readLoop(out, s)
	}
	return p, nil
}

func (p *muxPool) Close() {
	if p.closed.CompareAndSwap(false, true) {
		for _, ch := range p.channels {
			ch.close(errors.New("multiplexed proxy stopped"))
		}
	}
}

// Open creates a logical stream on one pooled SSH exec channel and copies bytes until closure.
func (p *muxPool) Open(conn net.Conn) error {
	if p.closed.Load() || len(p.channels) == 0 {
		return errors.New("SSH multiplex pool is closed")
	}
	ch := p.channels[p.next.Add(1)%uint64(len(p.channels))]
	id := ch.nextID.Add(1)
	stream := &muxStream{conn: conn}
	ch.mu.Lock()
	select {
	case <-ch.done:
		err := ch.err
		ch.mu.Unlock()
		return err
	default:
	}
	ch.streams[id] = stream
	ch.mu.Unlock()
	if err := ch.send(muxFrame{typ: muxOpen, id: id}); err != nil {
		ch.remove(id, stream)
		return err
	}
	buf := make([]byte, muxMaxFrame)
	for {
		n, readErr := conn.Read(buf)
		if n > 0 {
			if err := ch.send(muxFrame{typ: muxData, id: id, payload: buf[:n]}); err != nil {
				ch.remove(id, stream)
				return err
			}
		}
		if readErr != nil {
			_ = ch.send(muxFrame{typ: muxClose, id: id})
			ch.remove(id, stream)
			return nil
		}
	}
}

func (ch *muxChannel) send(f muxFrame) error {
	var h [9]byte
	h[0] = f.typ
	binary.BigEndian.PutUint32(h[1:5], f.id)
	binary.BigEndian.PutUint32(h[5:9], uint32(len(f.payload)))
	ch.mu.Lock()
	defer ch.mu.Unlock()
	select {
	case <-ch.done:
		return ch.err
	default:
	}
	if err := writeAll(ch.write, h[:]); err != nil {
		return err
	}
	if len(f.payload) > 0 {
		return writeAll(ch.write, f.payload)
	}
	return nil
}

func writeAll(w io.Writer, b []byte) error {
	for len(b) > 0 {
		n, err := w.Write(b)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

func (ch *muxChannel) readLoop(r io.Reader, s *ssh.Session) {
	defer s.Close()
	for {
		var h [9]byte
		if _, err := io.ReadFull(r, h[:]); err != nil {
			ch.close(fmt.Errorf("read multiplexed SSH channel: %w", err))
			return
		}
		size := binary.BigEndian.Uint32(h[5:9])
		if size > muxMaxFrame {
			ch.close(errors.New("invalid multiplex frame length"))
			return
		}
		payload := make([]byte, int(size))
		if _, err := io.ReadFull(r, payload); err != nil {
			ch.close(err)
			return
		}
		id := binary.BigEndian.Uint32(h[1:5])
		typ := h[0]
		ch.mu.Lock()
		stream := ch.streams[id]
		ch.mu.Unlock()
		if typ == muxOpenOK {
			continue
		}
		if typ == muxOpenErr {
			if stream != nil {
				ch.remove(id, stream)
				_ = stream.conn.Close()
			}
			continue
		}
		if typ == muxData && stream != nil {
			stream.writeMu.Lock()
			_, err := stream.conn.Write(payload)
			stream.writeMu.Unlock()
			if err != nil {
				_ = ch.send(muxFrame{typ: muxClose, id: id})
				ch.remove(id, stream)
				_ = stream.conn.Close()
			}
			continue
		}
		if typ == muxClose && stream != nil {
			ch.remove(id, stream)
			_ = stream.conn.Close()
		}
	}
}

func (ch *muxChannel) remove(id uint32, s *muxStream) {
	ch.mu.Lock()
	if ch.streams[id] == s {
		delete(ch.streams, id)
	}
	ch.mu.Unlock()
}
func (ch *muxChannel) close(err error) {
	ch.mu.Lock()
	select {
	case <-ch.done:
		ch.mu.Unlock()
		return
	default:
	}
	ch.err = err
	close(ch.done)
	streams := ch.streams
	ch.streams = make(map[uint32]*muxStream)
	ch.mu.Unlock()
	_ = ch.write.Close()
	for _, s := range streams {
		_ = s.conn.Close()
	}
}

func handleSOCKS(c net.Conn, p *muxPool) error { return p.Open(c) }
func shellQuote(s string) string               { return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'" }
