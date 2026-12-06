package scs

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"time"
)

// Codec is the interface for encoding/decoding session data to and from a byte
// slice for use by the session store.
type Codec interface {
	Encode(deadline time.Time, values map[string]interface{}) ([]byte, error)
	Decode([]byte) (deadline time.Time, values map[string]interface{}, err error)
}

// GobCodec is used for encoding/decoding session data to and from a byte
// slice using the encoding/gob package.
type GobCodec struct{}

// Encode converts a session deadline and values into a byte slice.
func (GobCodec) Encode(deadline time.Time, values map[string]interface{}) ([]byte, error) {
	aux := &struct {
		Deadline time.Time
		Values   map[string]interface{}
	}{
		Deadline: deadline,
		Values:   values,
	}

	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(&aux); err != nil {
		return nil, err
	}

	return b.Bytes(), nil
}

// Decode converts a byte slice into a session deadline and values.
func (GobCodec) Decode(b []byte) (time.Time, map[string]interface{}, error) {
	aux := &struct {
		Deadline time.Time
		Values   map[string]interface{}
	}{}

	r := bytes.NewReader(b)
	decodeErr := gob.NewDecoder(r).Decode(&aux)
	if decodeErr == nil {
		if aux.Values == nil {
			aux.Values = make(map[string]interface{})
		}
		return aux.Deadline, aux.Values, nil
	}

	// A previous version may have stored only the values map. Gob ignores
	// fields which are absent from the encoded value, so decoding into the
	// current envelope above handles most old records. The fallbacks below
	// cover stores which wrote a bare map or a JSON envelope.
	var values map[string]interface{}
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&values); err == nil && values != nil {
		return time.Time{}, values, nil
	}

	var jsonAux struct {
		Deadline time.Time
		Values   map[string]interface{}
		Expiry   time.Time
	}
	if err := json.Unmarshal(b, &jsonAux); err == nil && jsonAux.Values != nil {
		if jsonAux.Deadline.IsZero() {
			jsonAux.Deadline = jsonAux.Expiry
		}
		return jsonAux.Deadline, jsonAux.Values, nil
	}

	if err := json.Unmarshal(b, &values); err == nil && values != nil {
		return time.Time{}, values, nil
	}

	return time.Time{}, nil, decodeErr
}
