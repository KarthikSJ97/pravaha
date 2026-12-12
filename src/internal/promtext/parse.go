package promtext

import (
	"bufio"
	"bytes"
	"strconv"
	"strings"
)

// Sample is one Prometheus text exposition series (counters/gauges only).
type Sample struct {
	Name   string
	Labels map[string]string
	Value  float64
}

// Parse reads counters and gauges from Prometheus text format 0.0.4.
func Parse(body []byte) ([]Sample, error) {
	var out []Sample
	sc := bufio.NewScanner(bytes.NewReader(body))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, labels, val, ok := parseLine(line)
		if !ok {
			continue
		}
		out = append(out, Sample{Name: name, Labels: labels, Value: val})
	}
	return out, sc.Err()
}

func parseLine(line string) (name string, labels map[string]string, value float64, ok bool) {
	open := strings.IndexByte(line, '{')
	if open < 0 {
		parts := strings.Fields(line)
		if len(parts) != 2 {
			return "", nil, 0, false
		}
		v, err := strconv.ParseFloat(parts[1], 64)
		if err != nil {
			return "", nil, 0, false
		}
		return parts[0], nil, v, true
	}
	close := strings.IndexByte(line[open:], '}')
	if close < 0 {
		return "", nil, 0, false
	}
	close += open
	name = line[:open]
	valueStr := strings.TrimSpace(line[close+1:])
	v, err := strconv.ParseFloat(strings.Fields(valueStr)[0], 64)
	if err != nil {
		return "", nil, 0, false
	}
	labels = parseLabels(line[open+1 : close])
	return name, labels, v, true
}

func parseLabels(inner string) map[string]string {
	labels := make(map[string]string)
	for inner != "" {
		inner = strings.TrimPrefix(inner, ",")
		inner = strings.TrimSpace(inner)
		if inner == "" {
			break
		}
		eq := strings.IndexByte(inner, '=')
		if eq < 0 {
			break
		}
		key := inner[:eq]
		rest := inner[eq+1:]
		if len(rest) < 2 || rest[0] != '"' {
			break
		}
		end := strings.IndexByte(rest[1:], '"')
		if end < 0 {
			break
		}
		val := rest[1 : 1+end]
		labels[key] = val
		inner = rest[2+end:]
	}
	return labels
}

// CounterValue returns the value of the first sample matching name and labels.
func CounterValue(samples []Sample, name string, matchLabels map[string]string) (float64, bool) {
	for _, s := range samples {
		if s.Name != name {
			continue
		}
		if !labelsMatch(s.Labels, matchLabels) {
			continue
		}
		return s.Value, true
	}
	return 0, false
}

func labelsMatch(have, want map[string]string) bool {
	for k, v := range want {
		if have[k] != v {
			return false
		}
	}
	return true
}