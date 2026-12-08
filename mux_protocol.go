package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const muxMaxFrame = 32 * 1024
const muxHeaderSize = 9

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

// readMuxFrame 统一读取帧头和载荷，保持现有线协议不变。
func readMuxFrame(r io.Reader) (muxFrame, error) {
	var h [muxHeaderSize]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return muxFrame{}, err
	}
	size := binary.BigEndian.Uint32(h[5:9])
	if size > muxMaxFrame {
		return muxFrame{}, errors.New("invalid multiplex frame length")
	}
	f := muxFrame{typ: h[0], id: binary.BigEndian.Uint32(h[1:5]), payload: make([]byte, int(size))}
	if err := validateMuxFrame(f); err != nil {
		return muxFrame{}, err
	}
	if _, err := io.ReadFull(r, f.payload); err != nil {
		return muxFrame{}, err
	}
	return f, nil
}

func writeMuxFrame(w io.Writer, f muxFrame) error {
	if err := validateMuxFrame(f); err != nil {
		return err
	}
	var h [muxHeaderSize]byte
	h[0] = f.typ
	binary.BigEndian.PutUint32(h[1:5], f.id)
	binary.BigEndian.PutUint32(h[5:9], uint32(len(f.payload)))
	if err := writeAll(w, h[:]); err != nil {
		return err
	}
	return writeAll(w, f.payload)
}

func validateMuxFrame(f muxFrame) error {
	if f.typ < muxOpen || f.typ > muxOpenErr {
		return fmt.Errorf("unknown multiplex frame type %d", f.typ)
	}
	if len(f.payload) > muxMaxFrame {
		return errors.New("invalid multiplex frame length")
	}
	return nil
}

// writeAll 处理短写；调用方负责串行化同一传输上的完整帧。
func writeAll(w io.Writer, b []byte) error {
	for len(b) > 0 {
		n, err := w.Write(b)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(b) {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}
