package osc

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
)

// DecompressIfGzip returns plain OSC XML bytes (connector sends .osc.gz).
func DecompressIfGzip(data []byte) ([]byte, error) {
	if len(data) >= 2 && data[0] == 0x1f && data[1] == 0x8b {
		zr, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return nil, fmt.Errorf("gzip: %w", err)
		}
		defer zr.Close()
		out, err := io.ReadAll(zr)
		if err != nil {
			return nil, err
		}
		return out, nil
	}
	return data, nil
}