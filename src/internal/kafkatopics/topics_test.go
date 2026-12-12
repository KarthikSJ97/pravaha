package kafkatopics

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestTopicNamesStable(t *testing.T) {
	for _, topic := range All() {
		if !IsPravahaTopic(topic) {
			t.Fatalf("topic %q missing pravaha. prefix", topic)
		}
		if strings.Contains(topic, " ") {
			t.Fatalf("topic %q contains space", topic)
		}
	}
}

func TestEnvExampleDefinesTopics(t *testing.T) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("caller")
	}
	repoRoot := filepath.Clean(filepath.Join(filepath.Dir(file), "../../.."))
	envPath := filepath.Join(repoRoot, "deployments/docker/.env.example")
	data, err := os.ReadFile(envPath)
	if err != nil {
		t.Fatal(err)
	}
	body := string(data)
	for _, key := range []string{
		"PRAVAHA_OSM_RAW_TOPIC=",
		"PRAVAHA_OSM_RAW_SNAPSHOT_TOPIC=",
		"PRAVAHA_OSM_NORMALIZED_TOPIC=",
		"PRAVAHA_GITHUB_RAW_EVENTS_TOPIC=",
		"PRAVAHA_GITHUB_NORMALIZED_TOPIC=",
	} {
		if !strings.Contains(body, key) {
			t.Fatalf(".env.example missing %q", key)
		}
	}
}