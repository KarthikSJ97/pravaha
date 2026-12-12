package land

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Filesystem lands batches on a local path (dev HDFS namespace on a Docker volume).
type Filesystem struct {
	root string
}

func NewFilesystem(root string) (*Filesystem, error) {
	root = strings.TrimSpace(root)
	if root == "" {
		return nil, fmt.Errorf("hdfs dev root is required")
	}
	return &Filesystem{root: filepath.Clean(root)}, nil
}

// CommitBatch atomically writes NDJSON at relativePath under root (e.g. pravaha/normalized/osm/x.ndjson).
func (f *Filesystem) CommitBatch(relativePath string, data []byte) error {
	if len(data) == 0 {
		return fmt.Errorf("empty batch")
	}
	rel := filepath.Clean(filepath.FromSlash(strings.TrimPrefix(relativePath, "/")))
	if strings.HasPrefix(rel, "..") {
		return fmt.Errorf("invalid relative path")
	}
	dest := filepath.Join(f.root, rel)
	if err := os.MkdirAll(filepath.Dir(dest), 0o750); err != nil {
		return err
	}
	tmp := dest + ".tmp"
	if err := os.WriteFile(tmp, data, 0o640); err != nil {
		return err
	}
	if err := os.Rename(tmp, dest); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// Root returns the configured base directory.
func (f *Filesystem) Root() string { return f.root }