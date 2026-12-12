package archive

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
)

// IterateNDJSONEvents invokes fn for each non-empty JSON object line in gzip archive.
func IterateNDJSONEvents(gzipBytes []byte, fn func(line []byte) error) (lineCount int, err error) {
	if len(gzipBytes) < 2 {
		return 0, fmt.Errorf("archive payload too small")
	}
	zr, err := gzip.NewReader(bytes.NewReader(gzipBytes))
	if err != nil {
		return 0, fmt.Errorf("gzip header: %w", err)
	}
	defer zr.Close()

	scanner := bufio.NewScanner(zr)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		if !json.Valid(line) {
			return lineCount, fmt.Errorf("invalid json line at index %d", lineCount)
		}
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(line, &obj); err != nil {
			return lineCount, fmt.Errorf("json object line %d: %w", lineCount, err)
		}
		if len(obj) == 0 {
			return lineCount, fmt.Errorf("empty json object at line %d", lineCount)
		}
		if err := fn(line); err != nil {
			return lineCount, err
		}
		lineCount++
	}
	if err := scanner.Err(); err != nil {
		return lineCount, fmt.Errorf("read archive: %w", err)
	}
	if lineCount == 0 {
		return 0, fmt.Errorf("archive contains no event lines")
	}
	if _, err := io.Copy(io.Discard, zr); err != nil {
		return lineCount, fmt.Errorf("gzip trailer: %w", err)
	}
	return lineCount, nil
}

// ValidateGzipNDJSON checks gzip payload and that each non-empty line is a JSON object.
func ValidateGzipNDJSON(gzipBytes []byte) (lineCount int, err error) {
	return IterateNDJSONEvents(gzipBytes, func([]byte) error { return nil })
}
