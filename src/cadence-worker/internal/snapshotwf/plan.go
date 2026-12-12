package snapshotwf

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/KarthikSJ97/pravaha/src/internal/kafkatopics"
)

var regionRe = regexp.MustCompile(`^[a-z][a-z0-9-]{1,62}$`)

// Plan validates region and resolves Phase 1 bootstrap paths (no download).
func Plan(in Input) (Result, error) {
	region := strings.TrimSpace(in.Region)
	if region == "" {
		region = DefaultRegion
	}
	if !regionRe.MatchString(region) {
		return Result{}, fmt.Errorf("region %q: use lowercase letters, digits, and hyphens", region)
	}
	base := "/var/lib/pravaha/snapshots/" + region
	return Result{
		Region:               region,
		SnapshotTopic:        kafkatopics.OSMRawSnapshot,
		ExpectedManifestPath: base + ".manifest.json",
		ExpectedAlignPath:    base + ".alignment.json",
	}, nil
}
