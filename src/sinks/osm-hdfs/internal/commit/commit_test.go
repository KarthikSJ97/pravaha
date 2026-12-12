package commit

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/KarthikSJ97/pravaha/src/sinks/osm-hdfs/internal/land"
	"github.com/KarthikSJ97/pravaha/src/sinks/osm-hdfs/internal/manifest"
	"github.com/KarthikSJ97/pravaha/src/sinks/osm-hdfs/internal/sinkcheckpoint"
	"github.com/segmentio/kafka-go"
)

func TestFinalizeLinksOffsetsToPaths(t *testing.T) {
	root := t.TempDir()
	lander, err := land.NewFilesystem(root)
	if err != nil {
		t.Fatal(err)
	}
	ckptPath := filepath.Join(root, "pravaha/metadata/checkpoints/osm-hdfs-sink.checkpoint.json")
	store, err := sinkcheckpoint.OpenFile(ckptPath)
	if err != nil {
		t.Fatal(err)
	}
	f := Finalizer{Topic: "pravaha.osm.normalized.events", Lander: lander, Checkpoint: store, CheckpointPath: ckptPath}

	msgs := []kafka.Message{
		{Partition: 3, Offset: 40},
		{Partition: 3, Offset: 41},
	}
	data := []byte("{\"x\":1}\n{\"x\":2}\n")
	res, err := f.Finalize(msgs, data, 2)
	if err != nil {
		t.Fatal(err)
	}
	if res.Manifest.OffsetRanges[0].FirstOffset != 40 || res.Manifest.OffsetRanges[0].LastOffset != 41 {
		t.Fatalf("%+v", res.Manifest.OffsetRanges)
	}
	dataAbs := filepath.Join(root, filepath.FromSlash(res.Manifest.DataPath))
	if _, err := os.Stat(dataAbs); err != nil {
		t.Fatal(err)
	}
	manifestAbs := filepath.Join(root, filepath.FromSlash(manifest.RelativePath(res.Manifest.BatchID)))
	onDisk, err := manifest.ReadFile(manifestAbs)
	if err != nil {
		t.Fatal(err)
	}
	if onDisk.DataPath != res.Manifest.DataPath {
		t.Fatalf("manifest data_path %q vs %q", onDisk.DataPath, res.Manifest.DataPath)
	}

	res2, err := f.Finalize(msgs, data, 2)
	if err != nil {
		t.Fatal(err)
	}
	if !res2.Skipped {
		t.Fatal("expected idempotent skip")
	}
}