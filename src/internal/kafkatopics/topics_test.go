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

func TestInitScriptReferencesSameTopics(t *testing.T) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("caller")
	}
	repoRoot := filepath.Clean(filepath.Join(filepath.Dir(file), "../../.."))
	scriptPath := filepath.Join(repoRoot, "deployments/docker/config/kafka/init-topics.sh")
	data, err := os.ReadFile(scriptPath)
	if err != nil {
		t.Fatal(err)
	}
	body := string(data)
	for _, topic := range All() {
		if !strings.Contains(body, topic) {
			t.Fatalf("init-topics.sh missing %q", topic)
		}
	}
}