package config

import (
	"testing"

	"github.com/KarthikSJ97/pravaha/src/internal/cadence"
)

func TestLoadTestEnv(t *testing.T) {
	SetTestEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.WorkerEnabled {
		t.Fatal("worker off in tests")
	}
	if cfg.TaskList != cadence.DefaultTaskList {
		t.Fatalf("task list %q", cfg.TaskList)
	}
	if cfg.Port != 17933 || cfg.Domain != "pravaha" {
		t.Fatalf("host %s:%d domain %q", cfg.Host, cfg.Port, cfg.Domain)
	}
	if err := cfg.WorkerConfigOK(); err != nil {
		t.Fatal(err)
	}
	d := cfg.DialConfig()
	if d.Host != "localhost" || d.Port != 17933 {
		t.Fatalf("dial %+v", d)
	}
	if cfg.SparkSubmitURL != "http://spark-dev:18089" {
		t.Fatalf("spark submit url %q", cfg.SparkSubmitURL)
	}
}

func TestWorkerConfigOKWhenEnabled(t *testing.T) {
	SetTestEnv(t)
	t.Setenv("PRAVAHA_CADENCE_WORKER_ENABLED", "true")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.WorkerEnabled {
		t.Fatal("expected worker enabled")
	}
	if err := cfg.WorkerConfigOK(); err != nil {
		t.Fatal(err)
	}
}

func TestRequirePortRejectsZero(t *testing.T) {
	SetTestEnv(t)
	t.Setenv("PRAVAHA_CADENCE_PORT", "0")
	if _, err := Load(); err == nil {
		t.Fatal("expected port error")
	}
}
