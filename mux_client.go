package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"golang.org/x/crypto/ssh"
)

type muxStream struct {
	conn    net.Conn
	writeMu sync.Mutex
}
type muxChannel struct {
	write   io.WriteCloser
	session io.Closer
	writeMu sync.Mutex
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
		ch := &muxChannel{write: in, session: s, streams: make(map[uint32]*muxStream), done: make(chan struct{})}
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
	ch.writeMu.Lock()
	defer ch.writeMu.Unlock()
	ch.mu.Lock()
	select {
	case <-ch.done:
		err := ch.err
		ch.mu.Unlock()
		return err
	default:
	}
	ch.mu.Unlock()
	return writeMuxFrame(ch.write, f)
}

func (ch *muxChannel) readLoop(r io.Reader, s *ssh.Session) {
	defer s.Close()
	for {
		f, err := readMuxFrame(r)
		if err != nil {
			ch.close(fmt.Errorf("read multiplexed SSH channel: %w", err))
			return
		}
		id, typ, payload := f.id, f.typ, f.payload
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
			err := writeAll(stream.conn, payload)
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
	// 关闭底层 session，使阻塞的帧读写也能退出。
	if ch.session != nil {
		_ = ch.session.Close()
	}
	_ = ch.write.Close()
	for _, s := range streams {
		_ = s.conn.Close()
	}
}

func shellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'" }
