package replay

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
	"github.com/KarthikSJ97/pravaha/src/internal/kafkatopics"
)

const (
	ModeLive   = "live"
	ModeReplay = "replay"
)

// Profile selects live vs isolated replay namespaces (ADR 0013).
type Profile struct {
	Mode  string
	RunID string
}

func LoadProfile() (Profile, error) {
	mode := strings.ToLower(strings.TrimSpace(config.EnvOptional("INGESTION_MODE")))
	if mode == "" {
		mode = ModeLive
	}
	switch mode {
	case ModeLive:
		return Profile{Mode: ModeLive}, nil
	case ModeReplay:
		runID := strings.TrimSpace(config.EnvOptional("REPLAY_RUN_ID"))
		if runID == "" {
			return Profile{}, fmt.Errorf("REPLAY_RUN_ID is required when INGESTION_MODE=replay")
		}
		if err := ValidateRunID(runID); err != nil {
			return Profile{}, err
		}
		return Profile{Mode: ModeReplay, RunID: runID}, nil
	default:
		return Profile{}, fmt.Errorf("unsupported INGESTION_MODE %q (want live or replay)", mode)
	}
}

func (p Profile) ConsumerGroup(base string) string {
	if p.Mode != ModeReplay {
		return base
	}
	return fmt.Sprintf("%s-replay-%s", base, p.RunID)
}

func (p Profile) NormalizerTopics() (rawIn, normalizedOut string, err error) {
	if p.Mode != ModeReplay {
		return kafkatopics.OSMRawReplication, kafkatopics.OSMNormalizedEvents, nil
	}
	rawIn, err = RawReplicationTopic(p.RunID)
	if err != nil {
		return "", "", err
	}
	normalizedOut, err = NormalizedEventsTopic(p.RunID)
	return rawIn, normalizedOut, err
}

func (p Profile) NormalizerCheckpointPath() string {
	if p.Mode != ModeReplay {
		return ""
	}
	return filepath.Join("/var/lib/pravaha", "replay", p.RunID, "osm-parser.checkpoint.json")
}

func (p Profile) NormalizerQuarantinePath() string {
	if p.Mode != ModeReplay {
		return ""
	}
	return filepath.Join("/var/lib/pravaha", "replay", p.RunID, "quarantine", "osm", "raw")
}

func (p Profile) HDFSSinkNormalizedTopic() (string, error) {
	if p.Mode != ModeReplay {
		return kafkatopics.OSMNormalizedEvents, nil
	}
	return NormalizedEventsTopic(p.RunID)
}

func (p Profile) HDFSPathPrefix() string {
	if p.Mode != ModeReplay {
		return ""
	}
	prefix, _ := HDFSRootPrefix(p.RunID)
	return prefix
}

func (p Profile) HDFSSinkCheckpointPath(hdfsRoot string) string {
	if p.Mode != ModeReplay {
		return ""
	}
	prefix, _ := HDFSRootPrefix(p.RunID)
	return filepath.Join(hdfsRoot, prefix, "metadata", "checkpoints", "osm-hdfs-sink.checkpoint.json")
}

func (p Profile) HDFSSinkQuarantinePath(hdfsRoot string) string {
	if p.Mode != ModeReplay {
		return ""
	}
	prefix, _ := HDFSRootPrefix(p.RunID)
	return filepath.Join(hdfsRoot, prefix, "quarantine", "osm", "normalized")
}

func (p Profile) ReplayRunIDPtr() *string {
	if p.Mode != ModeReplay {
		return nil
	}
	id := p.RunID
	return &id
}