package v1

import "encoding/json"

// ParseAndValidate decodes Kafka wire bytes into an envelope and checks v1 required fields.
func ParseAndValidate(wire []byte) (Envelope, error) {
	var e Envelope
	if err := json.Unmarshal(wire, &e); err != nil {
		return Envelope{}, err
	}
	if err := e.Validate(); err != nil {
		return Envelope{}, err
	}
	return e, nil
}