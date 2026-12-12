package promtext

import "testing"

func TestParseCounterWithLabels(t *testing.T) {
	body := `pravaha_osm_normalizer_events_published_total{service="osm-normalizer-replay",ingestion_mode="replay",replay_run_id="dev-smoke-1"} 9
`
	samples, err := Parse([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	v, ok := CounterValue(samples, "pravaha_osm_normalizer_events_published_total", map[string]string{
		"ingestion_mode": "replay",
		"replay_run_id":  "dev-smoke-1",
	})
	if !ok || v != 9 {
		t.Fatalf("v=%v ok=%v", v, ok)
	}
}