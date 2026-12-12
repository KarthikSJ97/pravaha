package cadence

import "testing"

func TestHostPort(t *testing.T) {
	got := HostPort("localhost", 17933)
	if got != "localhost:17933" {
		t.Fatalf("got %q", got)
	}
	got = HostPort("::1", 7933)
	if got != "[::1]:7933" {
		t.Fatalf("ipv6 got %q", got)
	}
}

func TestDialConfigHostPort(t *testing.T) {
	_, err := (DialConfig{Host: "", Port: 7933}).hostPort()
	if err == nil {
		t.Fatal("expected empty host error")
	}
	_, err = (DialConfig{Host: "cadence", Port: 0}).hostPort()
	if err == nil {
		t.Fatal("expected bad port error")
	}
	hp, err := (DialConfig{Host: "cadence", Port: 7933}).hostPort()
	if err != nil {
		t.Fatal(err)
	}
	if hp != "cadence:7933" {
		t.Fatalf("got %q", hp)
	}
}

func TestDialConfigDefaults(t *testing.T) {
	cfg := DialConfig{}
	if cfg.clientName() != DefaultClientName {
		t.Fatalf("client name %q", cfg.clientName())
	}
	if cfg.domain() != "pravaha" {
		t.Fatalf("domain %q", cfg.domain())
	}
}

func TestConstants(t *testing.T) {
	if DefaultTaskList != "pravaha-lifecycle" {
		t.Fatalf("task list %q", DefaultTaskList)
	}
	if FrontendService != "cadence-frontend" {
		t.Fatalf("frontend %q", FrontendService)
	}
}
