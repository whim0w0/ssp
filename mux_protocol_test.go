package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

type shortWriter struct{ bytes.Buffer }

func (w *shortWriter) Write(p []byte) (int, error) {
	if len(p) > 2 {
		p = p[:2]
	}
	return w.Buffer.Write(p)
}

type zeroWriter struct{}

func (zeroWriter) Write([]byte) (int, error) { return 0, nil }

func TestMuxFrameRoundTrip(t *testing.T) {
	for _, typ := range []byte{muxOpen, muxData, muxClose, muxOpenOK, muxOpenErr} {
		f := muxFrame{typ: typ, id: 0x12345678}
		if typ == muxData {
			f.payload = bytes.Repeat([]byte("x"), muxMaxFrame)
		}
		var w shortWriter
		if err := writeMuxFrame(&w, f); err != nil {
			t.Fatal(err)
		}
		wire := w.Bytes()
		if wire[0] != typ || binary.BigEndian.Uint32(wire[1:5]) != f.id || int(binary.BigEndian.Uint32(wire[5:9])) != len(f.payload) {
			t.Fatal("wire format changed")
		}
		got, err := readMuxFrame(&w)
		if err != nil {
			t.Fatal(err)
		}
		if got.typ != f.typ || got.id != f.id || !bytes.Equal(got.payload, f.payload) {
			t.Fatalf("frame mismatch: %#v", got)
		}
	}
}

func TestMuxFrameRejectsInvalidInput(t *testing.T) {
	for _, tc := range []struct {
		name string
		wire []byte
		want error
	}{
		{"empty", nil, io.EOF},
		{"truncated header", []byte{muxData}, io.ErrUnexpectedEOF},
		{"truncated payload", []byte{muxData, 0, 0, 0, 1, 0, 0, 0, 2, 1}, io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := readMuxFrame(bytes.NewReader(tc.wire))
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
	for _, f := range []muxFrame{{typ: 0}, {typ: 255}, {typ: muxData, payload: make([]byte, muxMaxFrame+1)}} {
		if err := writeMuxFrame(io.Discard, f); err == nil {
			t.Fatal("accepted invalid frame")
		}
	}
	header := make([]byte, muxHeaderSize)
	header[0] = muxData
	binary.BigEndian.PutUint32(header[5:9], muxMaxFrame+1)
	if _, err := readMuxFrame(bytes.NewReader(header)); err == nil {
		t.Fatal("accepted oversized frame")
	}
	if _, err := readMuxFrame(bytes.NewReader([]byte{255, 0, 0, 0, 1, 0, 0, 0, 0})); err == nil {
		t.Fatal("accepted unknown frame type")
	}
}

func TestWriteAllZeroProgress(t *testing.T) {
	if err := writeAll(zeroWriter{}, []byte("x")); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("got %v", err)
	}
}
