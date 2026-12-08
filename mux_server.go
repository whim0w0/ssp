package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"time"
)

// serveMuxServer multiplexes many logical TCP connections over one SSH exec stream.
// serveMuxServer 保留命令入口，协议处理器不依赖进程标准输入输出。
func serveMuxServer(port int) error {
	return runMuxServer(os.Stdin, os.Stdout, port)
}

func runMuxServer(input io.Reader, output io.Writer, port int) error {
	streams := make(map[uint32]net.Conn)
	var mu sync.Mutex
	var writeMu sync.Mutex
	writeFrame := func(typ byte, id uint32, payload []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return writeMuxFrame(output, muxFrame{typ: typ, id: id, payload: payload})
	}
	closeStream := func(id uint32) {
		mu.Lock()
		c := streams[id]
		delete(streams, id)
		mu.Unlock()
		if c != nil {
			_ = c.Close()
		}
	}
	// 任意返回路径都回收活动连接，避免错误帧导致连接遗留。
	defer func() {
		mu.Lock()
		defer mu.Unlock()
		for _, c := range streams {
			_ = c.Close()
		}
	}()
	for {
		f, err := readMuxFrame(input)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		id, typ, payload := f.id, f.typ, f.payload
		switch typ {
		case muxOpen:
			c, e := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), 15*time.Second)
			if e != nil {
				_ = writeFrame(muxOpenErr, id, nil)
				continue
			}
			mu.Lock()
			streams[id] = c
			mu.Unlock()
			if e = writeFrame(muxOpenOK, id, nil); e != nil {
				return e
			}
			go func(id uint32, c net.Conn) {
				buf := make([]byte, muxMaxFrame)
				for {
					n, e := c.Read(buf)
					if n > 0 {
						if x := writeFrame(muxData, id, buf[:n]); x != nil {
							closeStream(id)
							return
						}
					}
					if e != nil {
						_ = writeFrame(muxClose, id, nil)
						closeStream(id)
						return
					}
				}
			}(id, c)
		case muxData:
			mu.Lock()
			c := streams[id]
			mu.Unlock()
			if c != nil {
				if err := writeAll(c, payload); err != nil {
					closeStream(id)
					_ = writeFrame(muxClose, id, nil)
				}
			}
		case muxClose:
			closeStream(id)
		default:
			return fmt.Errorf("unknown multiplex frame type %d", typ)
		}
	}
}
