package lakepaths

import (
	"fmt"
	"strings"
)

const (
	LayerBronze = "bronze"
	LayerSilver = "silver"
	LayerGold   = "gold"
)

func lakeRoot(pathPrefix string) string {
	if strings.TrimSpace(pathPrefix) == "" {
		return "pravaha"
	}
	return strings.Trim(strings.TrimSpace(pathPrefix), "/")
}

// BronzeNormalizedOSMDataPath is the Phase 2 sink data path (ADR 0014 bronze alias).
func BronzeNormalizedOSMDataPath(pathPrefix, ingestDate, batchID string) string {
	root := lakeRoot(pathPrefix)
	return fmt.Sprintf("%s/normalized/osm/ingest_date=%s/batch-%s.ndjson",
		root, ingestDate, batchID)
}

// BronzeNormalizedOSMManifestPath is the Phase 2 sink manifest path.
func BronzeNormalizedOSMManifestPath(pathPrefix, batchID string) string {
	root := lakeRoot(pathPrefix)
	return fmt.Sprintf("%s/metadata/manifests/normalized/osm/%s.manifest.json", root, batchID)
}

// BronzeNormalizedGitHubDataPath is the GitHub normalized bronze landing path (Phase 7).
func BronzeNormalizedGitHubDataPath(pathPrefix, ingestDate, batchID string) string {
	root := lakeRoot(pathPrefix)
	return fmt.Sprintf("%s/normalized/github/ingest_date=%s/batch-%s.ndjson",
		root, ingestDate, batchID)
}

// BronzeNormalizedGitHubManifestPath is the GitHub normalized batch manifest path.
func BronzeNormalizedGitHubManifestPath(pathPrefix, batchID string) string {
	root := lakeRoot(pathPrefix)
	return fmt.Sprintf("%s/metadata/manifests/normalized/github/%s.manifest.json", root, batchID)
}

// BronzeRawGitHubEventsDataPath lands raw Kafka event lines under raw/github/events (Phase 7).
func BronzeRawGitHubEventsDataPath(pathPrefix, ingestDate, batchID string) string {
	root := lakeRoot(pathPrefix)
	return fmt.Sprintf("%s/raw/github/events/ingest_date=%s/batch-%s.ndjson",
		root, ingestDate, batchID)
}

// BronzeRawGitHubManifestPath is the GitHub raw batch manifest path.
func BronzeRawGitHubManifestPath(pathPrefix, batchID string) string {
	root := lakeRoot(pathPrefix)
	return fmt.Sprintf("%s/metadata/manifests/raw/github/%s.manifest.json", root, batchID)
}

// SilverOSMDataPath is a deterministic Silver partition file (format decided in Spark slice).
func SilverOSMDataPath(pathPrefix, dataset, ingestDate, partID string) string {
	root := lakeRoot(pathPrefix)
	return fmt.Sprintf("%s/silver/osm/%s/ingest_date=%s/part-%s.parquet",
		root, dataset, ingestDate, partID)
}

// SilverOSMRunManifestPath stores per-ETL-run metadata under metadata/manifests.
func SilverOSMRunManifestPath(pathPrefix, dataset, runID string) string {
	root := lakeRoot(pathPrefix)
	return fmt.Sprintf("%s/metadata/manifests/silver/osm/%s/%s.manifest.json", root, dataset, runID)
}

// GoldOSMDatasetRoot is the root directory for a Gold dataset (partitions in later slices).
func GoldOSMDatasetRoot(pathPrefix, dataset string) string {
	root := lakeRoot(pathPrefix)
	return fmt.Sprintf("%s/gold/osm/%s", root, dataset)
}

// GoldOSMDataPath is a deterministic Gold partition file (ingest_date hive partition).
func GoldOSMDataPath(pathPrefix, dataset, ingestDate, partID string) string {
	root := lakeRoot(pathPrefix)
	return fmt.Sprintf("%s/gold/osm/%s/ingest_date=%s/part-%s.parquet",
		root, dataset, ingestDate, partID)
}

// SparkETLRunManifestPath is the canonical Spark job run record (contract v1).
func SparkETLRunManifestPath(pathPrefix, jobID, runID string) string {
	root := lakeRoot(pathPrefix)
	return fmt.Sprintf("%s/metadata/manifests/spark-etl/%s/%s.manifest.json", root, jobID, runID)
}

// SparkETLCheckpointPath is the curated processing checkpoint (ADR 0015).
func SparkETLCheckpointPath(pathPrefix, jobID string) string {
	root := lakeRoot(pathPrefix)
	return fmt.Sprintf("%s/metadata/checkpoints/spark-etl/%s.checkpoint.json", root, jobID)
}

// SparkETLQualityReportPath is the data-quality report next to the ETL run manifest.
func SparkETLQualityReportPath(pathPrefix, jobID, runID string) string {
	root := lakeRoot(pathPrefix)
	return fmt.Sprintf("%s/metadata/manifests/spark-etl/%s/%s.dq.json", root, jobID, runID)
}
