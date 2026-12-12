// replay-print-topics resolves ADR 0013 topic and HDFS names for a run_id (dev helper).
package main

import (
	"flag"
	"fmt"
	"os"

	bench "github.com/KarthikSJ97/pravaha/src/contracts/benchmark-run/v1"
)

func main() {
	runID := flag.String("run-id", "", "replay run_id (required)")
	mode := flag.String("mode", "replay", "live or replay")
	source := flag.String("source", "osm", "osm or github")
	flag.Parse()
	if *runID == "" {
		fmt.Fprintln(os.Stderr, "run-id is required")
		os.Exit(2)
	}
	m, err := bench.NewManifestForSource(*runID, bench.Mode(*mode), "", *source)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("run_id=%s mode=%s source=%s\n", m.RunID, m.Mode, m.Source)
	fmt.Printf("raw_topic=%s\n", m.RawTopic)
	if m.NormalizedTopic != "" {
		fmt.Printf("normalized_topic=%s\n", m.NormalizedTopic)
	}
	if m.HDFSRootPrefix != "" {
		fmt.Printf("hdfs_root_prefix=%s\n", m.HDFSRootPrefix)
	}
}