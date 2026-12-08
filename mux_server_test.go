package main

import (
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

type muxOpenNotifier struct {
	once   sync.Once
	opened chan struct{}
}

func (w *muxOpenNotifier) Write(p []byte) (int, error) {
	if len(p) == muxHeaderSize && p[0] == muxOpenOK {
		w.once.Do(func() { close(w.opened) })
	}
	return len(p), nil
}

func TestMuxServerErrorClosesActiveConnection(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, e := listener.Accept()
		if e == nil {
			accepted <- c
		}
	}()
	input, writer := io.Pipe()
	defer input.Close()
	defer writer.Close()
	output := &muxOpenNotifier{opened: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- runMuxServer(input, output, listener.Addr().(*net.TCPAddr).Port) }()
	if err = writeMuxFrame(writer, muxFrame{typ: muxOpen, id: 1}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-output.opened:
	case <-time.After(3 * time.Second):
		t.Fatal("stream not opened")
	}
	var target net.Conn
	select {
	case target = <-accepted:
	case <-time.After(3 * time.Second):
		t.Fatal("connection not accepted")
	}
	defer target.Close()
	// 收到非法帧时，也必须经过统一清理路径。
	if _, err = writer.Write([]byte{255, 0, 0, 0, 1, 0, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-done:
		if err == nil {
			t.Fatal("invalid frame accepted")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("server did not exit")
	}
	_ = target.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err = target.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("target was not closed: %v", err)
	}
}
