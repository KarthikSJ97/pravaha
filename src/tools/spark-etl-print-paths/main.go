// spark-etl-print-paths prints ADR 0014 lake paths for dev inspection.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/KarthikSJ97/pravaha/src/internal/lakepaths"
)

func main() {
	prefix := flag.String("path-prefix", "", "optional HDFS path prefix (e.g. pravaha/replay/run_id=dev-1)")
	jobID := flag.String("job-id", "osm-bronze-to-silver", "Spark job id")
	runID := flag.String("run-id", "example-run", "ETL run id")
	batchID := flag.String("batch-id", "examplebatch", "bronze batch id")
	flag.Parse()

	fmt.Printf("bronze_data=%s\n", lakepaths.BronzeNormalizedOSMDataPath(*prefix, "2026-12-12", *batchID))
	fmt.Printf("bronze_manifest=%s\n", lakepaths.BronzeNormalizedOSMManifestPath(*prefix, *batchID))
	fmt.Printf("silver_data=%s\n", lakepaths.SilverOSMDataPath(*prefix, "normalized_events", "2026-12-12", "0001"))
	fmt.Printf("spark_etl_manifest=%s\n", lakepaths.SparkETLRunManifestPath(*prefix, *jobID, *runID))
	fmt.Printf("spark_etl_dq_report=%s\n", lakepaths.SparkETLQualityReportPath(*prefix, *jobID, *runID))
	fmt.Printf("spark_etl_checkpoint=%s\n", lakepaths.SparkETLCheckpointPath(*prefix, *jobID))
	fmt.Printf("gold_root=%s\n", lakepaths.GoldOSMDatasetRoot(*prefix, "event_counts"))
	fmt.Printf("gold_data=%s\n", lakepaths.GoldOSMDataPath(*prefix, "event_counts", "2026-12-12", "0001"))
	if *prefix == "" {
		fmt.Fprintln(os.Stderr, "tip: use -path-prefix for replay namespaces (ADR 0013)")
	}
}
