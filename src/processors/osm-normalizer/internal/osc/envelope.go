package osc

import (
	"encoding/json"
	"time"

	envelope "github.com/KarthikSJ97/pravaha/src/contracts/event-envelope/v1"
)

const sourceName = "osm"

type payloadBody struct {
	ReplicationSequence int64             `json:"replication_sequence"`
	ChangeAction        string            `json:"change_action"`
	Primitive           string            `json:"primitive"`
	ObjectID            string            `json:"object_id"`
	ObjectVersion       string            `json:"object_version"`
	Tags                map[string]string `json:"tags,omitempty"`
	RawXML              string            `json:"raw_xml"`
}

// ToEnvelope maps a primitive change to envelope v1.
func ToEnvelope(replicationSequence int64, ch Change, ingestedAt time.Time) (envelope.Envelope, error) {
	body, err := json.Marshal(payloadBody{
		ReplicationSequence: replicationSequence,
		ChangeAction:        ch.Action,
		Primitive:           ch.Type,
		ObjectID:            ch.ID,
		ObjectVersion:       ch.Version,
		Tags:                ch.Tags,
		RawXML:              ch.RawXML,
	})
	if err != nil {
		return envelope.Envelope{}, err
	}
	e := envelope.Envelope{
		SchemaVersion: envelope.SchemaVersion,
		Source:        sourceName,
		SourceEventID: SourceEventID(replicationSequence, ch),
		SourceCursor:  SourceCursor(replicationSequence),
		IngestedAt:    ingestedAt.UTC(),
		EntityType:    ch.Type,
		EntityID:      ch.ID,
		Operation:     ch.Action,
		PayloadFormat: "osm.osc.primitive+json",
		Payload:       body,
		ReplayRunID:   nil,
	}
	return e, e.Validate()
}