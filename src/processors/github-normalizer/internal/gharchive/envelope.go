package gharchive

import (
	"encoding/json"
	"time"

	envelope "github.com/KarthikSJ97/pravaha/src/contracts/event-envelope/v1"
	githubv1 "github.com/KarthikSJ97/pravaha/src/contracts/github-event/v1"
)

const sourceName = "github"

// SourceEventID returns the platform logical identity for a GH Archive event id.
func SourceEventID(id string) string {
	return "github:" + id
}

// ToEnvelope maps a validated GH Archive event to envelope v1.
func ToEnvelope(ev githubv1.Event, rawPayload json.RawMessage, archiveHour string, ingestedAt time.Time) (envelope.Envelope, error) {
	eventTime, err := time.Parse(time.RFC3339, ev.CreatedAt)
	if err != nil {
		return envelope.Envelope{}, err
	}
	et := eventTime.UTC()
	e := envelope.Envelope{
		SchemaVersion: envelope.SchemaVersion,
		Source:        sourceName,
		SourceEventID: SourceEventID(ev.ID),
		SourceCursor:  archiveHour,
		EventTime:     &et,
		IngestedAt:    ingestedAt.UTC(),
		PayloadFormat: "github.archive.v1",
		Payload:       rawPayload,
		ReplayRunID:   nil,
		Extensions: map[string]any{
			"github_event_type": ev.Type,
		},
	}
	return e, e.Validate()
}
