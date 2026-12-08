package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync/atomic"

	"golang.org/x/crypto/ssh"
	"golang.org/x/term"
)

// interactiveSSH owns the terminal, forwards shell input, and switches to proxy mode on Ctrl+].
func interactiveSSH(client *ssh.Client, listenAddr, remoteBin string, channelCount int, keepaliveErr <-chan error) error {
	f := int(os.Stdin.Fd())
	if !term.IsTerminal(f) {
		return errors.New("interactive SSH requires a terminal")
	}
	session, err := client.NewSession()
	if err != nil {
		return err
	}
	defer session.Close()
	in, err := session.StdinPipe()
	if err != nil {
		return err
	}
	out, err := session.StdoutPipe()
	if err != nil {
		return err
	}
	w, h, err := term.GetSize(f)
	if err != nil {
		w, h = 80, 24
	}
	modes := ssh.TerminalModes{ssh.ECHO: 1, ssh.TTY_OP_ISPEED: 14400, ssh.TTY_OP_OSPEED: 14400}
	if err = session.RequestPty("xterm-256color", h, w, modes); err != nil {
		return err
	}
	old, err := term.MakeRaw(f)
	if err != nil {
		return fmt.Errorf("set local terminal to raw mode: %w", err)
	}
	defer term.Restore(f, old)
	if err = session.Shell(); err != nil {
		return fmt.Errorf("start remote interactive shell: %w", err)
	}

	var remotePort atomic.Int64
	// Read terminal input one byte at a time so Ctrl+] can be intercepted.
	input := make(chan byte)
	inputDone := make(chan struct{})
	defer close(inputDone)
	go func() {
		b := make([]byte, 64)
		for {
			n, e := os.Stdin.Read(b)
			if e != nil {
				close(input)
				return
			}
			for _, key := range b[:n] {
				select {
				case input <- key:
				case <-inputDone:
					return
				}
			}
		}
	}()
	finished := make(chan error, 1)
	go func() { finished <- session.Wait() }()
	go copyShellOutput(out, os.Stdout, &remotePort)
	fmt.Printf("Interactive SSH ready. Run `ssp server` on the server; when READY appears, press Ctrl+] to start SOCKS5 at %s.\r\n", listenAddr)
	for {
		select {
		case err, ok := <-keepaliveErr:
			if !ok {
				keepaliveErr = nil
				continue
			}
			return fmt.Errorf("SSH keepalive lost the connection: %w", err)
		case err := <-finished:
			if err != nil {
				return fmt.Errorf("remote interactive SSH session ended: %w", err)
			}
			fmt.Fprintln(os.Stderr, "Remote interactive SSH session closed normally.")
			return nil
		case b, ok := <-input:
			if !ok {
				return errors.New("local terminal input closed while the SSH session was still active")
			}
			if b == 0x1d {
				port := int(remotePort.Load())
				if port == 0 {
					fmt.Print("\r\nNo running ssp server detected. Run `ssp server` first.\r\n")
					continue
				}
				if err := runProxy(client, in, input, listenAddr, port, remoteBin, channelCount, &remotePort, keepaliveErr); err != nil {
					fmt.Fprintf(os.Stderr, "\r\nProxy stopped: %v\r\n", err)
				}
				continue
			}
			if _, err := in.Write([]byte{b}); err != nil {
				return err
			}
		}
	}
}

// copyShellOutput mirrors remote terminal output and detects the helper readiness markers.
func copyShellOutput(src io.Reader, dst io.Writer, port *atomic.Int64) {
	buf := make([]byte, 1024)
	var tail string
	for {
		n, err := src.Read(buf)
		if n > 0 {
			_, _ = dst.Write(buf[:n])
			// Keep a short rolling window because terminal reads may split a marker.
			tail += string(buf[:n])
			if i := strings.LastIndex(tail, "SSP_READY:"); i >= 0 {
				value := tail[i+len("SSP_READY:"):]
				if j := strings.IndexAny(value, "\r\n"); j >= 0 {
					if p, e := strconv.Atoi(strings.TrimSpace(value[:j])); e == nil && p > 0 && p < 65536 {
						port.Store(int64(p))
					}
				}
			}
			if strings.Contains(tail, "SSP_STOPPED") {
				port.Store(0)
			}
			if len(tail) > 128 {
				tail = tail[len(tail)-128:]
			}
		}
		if err != nil {
			return
		}
	}
}
