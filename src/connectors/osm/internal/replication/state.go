package replication

import (
	"bufio"
	"fmt"
	"strconv"
	"strings"
)

// State is parsed from the replication feed state.txt resource.
type State struct {
	Sequence  int64
	Timestamp string
}

// ParseState reads sequenceNumber and timestamp from OSM replication state.txt.
func ParseState(body string) (State, error) {
	var st State
	scanner := bufio.NewScanner(strings.NewReader(body))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "sequenceNumber=") {
			v := strings.TrimPrefix(line, "sequenceNumber=")
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return State{}, fmt.Errorf("sequenceNumber: %w", err)
			}
			st.Sequence = n
			continue
		}
		if strings.HasPrefix(line, "timestamp=") {
			st.Timestamp = strings.TrimPrefix(line, "timestamp=")
		}
	}
	if err := scanner.Err(); err != nil {
		return State{}, err
	}
	if st.Sequence <= 0 {
		return State{}, fmt.Errorf("sequenceNumber missing or invalid")
	}
	return st, nil
}