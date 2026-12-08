package main

import (
	"bytes"
	"io"
	"strings"
	"sync/atomic"
	"testing"
)

// chunkReader 模拟 SSH 输出把就绪标记拆成多段的情况。
type chunkReader struct{ chunks []string }

func (r *chunkReader) Read(p []byte) (int, error) {
	if len(r.chunks) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.chunks[0])
	r.chunks[0] = r.chunks[0][n:]
	if r.chunks[0] == "" {
		r.chunks = r.chunks[1:]
	}
	return n, nil
}

func TestShellOutputMarkers(t *testing.T) {
	tests := []struct {
		name   string
		chunks []string
		want   int64
	}{
		{"split ready", []string{"shell\r\nSSP_RE", "ADY:123", "45\r\n"}, 12345},
		{"stop", []string{"SSP_READY:12345\r\n", "SSP_STOPPED\r\n"}, 0},
		{"invalid port", []string{"SSP_READY:65536\r\n"}, 0},
		{"incomplete", []string{"SSP_READY:12345"}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var port atomic.Int64
			var out bytes.Buffer
			copyShellOutput(&chunkReader{chunks: append([]string(nil), tt.chunks...)}, &out, &port)
			if port.Load() != tt.want {
				t.Fatalf("port=%d, want %d", port.Load(), tt.want)
			}
			if out.String() != strings.Join(tt.chunks, "") {
				t.Fatal("shell output changed")
			}
		})
	}
}
