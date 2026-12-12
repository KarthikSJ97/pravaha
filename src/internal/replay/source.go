package replay

import (
	"fmt"
	"strings"

	"github.com/KarthikSJ97/pravaha/src/internal/kafkatopics"
)

const (
	SourceOSM    = "osm"
	SourceGitHub = "github"
)

// NormalizeSource coalesces empty to OSM and validates known sources.
func NormalizeSource(source string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(source))
	if s == "" {
		return SourceOSM, nil
	}
	if s != SourceOSM && s != SourceGitHub {
		return "", fmt.Errorf("unsupported replay source %q (want osm or github)", source)
	}
	return s, nil
}

// RawTopicForSource resolves live or replay raw ingest topics.
func RawTopicForSource(source, runID string, replay bool) (string, error) {
	src, err := NormalizeSource(source)
	if err != nil {
		return "", err
	}
	if !replay {
		switch src {
		case SourceOSM:
			return kafkatopics.OSMRawReplication, nil
		case SourceGitHub:
			return kafkatopics.GitHubRawEvents, nil
		default:
			return "", fmt.Errorf("unsupported source %q", src)
		}
	}
	switch src {
	case SourceOSM:
		return RawReplicationTopic(runID)
	case SourceGitHub:
		return GitHubRawEventsTopic(runID)
	default:
		return "", fmt.Errorf("unsupported source %q", src)
	}
}

// NormalizedTopicForSource resolves live or replay normalized topics.
func NormalizedTopicForSource(source, runID string, replay bool) (string, error) {
	src, err := NormalizeSource(source)
	if err != nil {
		return "", err
	}
	if !replay {
		switch src {
		case SourceOSM:
			return kafkatopics.OSMNormalizedEvents, nil
		case SourceGitHub:
			return kafkatopics.GitHubNormalizedEvents, nil
		default:
			return "", fmt.Errorf("unsupported source %q", src)
		}
	}
	switch src {
	case SourceOSM:
		return NormalizedEventsTopic(runID)
	case SourceGitHub:
		return GitHubNormalizedEventsTopic(runID)
	default:
		return "", fmt.Errorf("unsupported source %q", src)
	}
}