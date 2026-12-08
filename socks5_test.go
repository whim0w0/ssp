package main

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"
)

func TestSOCKS5ConnectAndRelay(t *testing.T) {
	for _, addressType := range []byte{1, 3} {
		t.Run(map[byte]string{1: "IPv4", 3: "domain"}[addressType], func(t *testing.T) {
			target, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer target.Close()
			go func() {
				c, err := target.Accept()
				if err != nil {
					return
				}
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(3 * time.Second))
				payload := make([]byte, 4)
				if _, err = io.ReadFull(c, payload); err == nil {
					_, _ = c.Write(payload)
				}
			}()
			client, server := net.Pipe()
			defer client.Close()
			defer server.Close()
			_ = client.SetDeadline(time.Now().Add(3 * time.Second))
			done := make(chan error, 1)
			go func() { done <- tunnelOne(server) }()
			if _, err = client.Write([]byte{5, 1, 0}); err != nil {
				t.Fatal(err)
			}
			method := make([]byte, 2)
			if _, err = io.ReadFull(client, method); err != nil || !bytes.Equal(method, []byte{5, 0}) {
				t.Fatalf("method reply %v: %v", method, err)
			}
			request := []byte{5, 1, 0, addressType}
			if addressType == 1 {
				request = append(request, 127, 0, 0, 1)
			} else {
				host := "127.0.0.1"
				request = append(request, byte(len(host)))
				request = append(request, host...)
			}
			var port [2]byte
			binary.BigEndian.PutUint16(port[:], uint16(target.Addr().(*net.TCPAddr).Port))
			request = append(request, port[:]...)
			if _, err = client.Write(request); err != nil {
				t.Fatal(err)
			}
			reply := make([]byte, 10)
			if _, err = io.ReadFull(client, reply); err != nil || reply[1] != 0 {
				t.Fatalf("CONNECT reply %v: %v", reply, err)
			}
			if _, err = client.Write([]byte("ping")); err != nil {
				t.Fatal(err)
			}
			payload := make([]byte, 4)
			if _, err = io.ReadFull(client, payload); err != nil || string(payload) != "ping" {
				t.Fatalf("relay %q: %v", payload, err)
			}
			_ = client.Close()
			select {
			case err = <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("relay did not stop")
			}
		})
	}
}

func TestSOCKS5RejectsInvalidVersion(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	_ = client.SetDeadline(time.Now().Add(3 * time.Second))
	done := make(chan error, 1)
	go func() { done <- tunnelOne(server) }()
	if _, err := client.Write([]byte{4, 1}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("accepted unsupported SOCKS version")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("handshake did not stop")
	}
}
