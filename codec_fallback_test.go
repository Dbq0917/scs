package scs

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func TestGobCodecDecodeLegacyBareValuesMap(t *testing.T) {
	expected := map[string]interface{}{
		"nickname": "alice",
		"role":     "agent",
	}

	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(expected); err != nil {
		t.Fatal(err)
	}

	deadline, values, err := (GobCodec{}).Decode(b.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if !deadline.IsZero() {
		t.Fatalf("expected zero deadline, got %v", deadline)
	}
	if !reflect.DeepEqual(values, expected) {
		t.Fatalf("got %#v; expected %#v", values, expected)
	}
}

func TestGobCodecDecodeLegacyJSONEnvelope(t *testing.T) {
	expectedDeadline := time.Now().Add(time.Hour).UTC().Round(time.Nanosecond)
	expectedValues := map[string]interface{}{
		"nickname": "alice",
	}

	data, err := json.Marshal(struct {
		Deadline time.Time
		Values   map[string]interface{}
	}{
		Deadline: expectedDeadline,
		Values:   expectedValues,
	})
	if err != nil {
		t.Fatal(err)
	}

	deadline, values, err := (GobCodec{}).Decode(data)
	if err != nil {
		t.Fatal(err)
	}
	if !deadline.Equal(expectedDeadline) {
		t.Fatalf("got deadline %v; expected %v", deadline, expectedDeadline)
	}
	if !reflect.DeepEqual(values, expectedValues) {
		t.Fatalf("got %#v; expected %#v", values, expectedValues)
	}
}

func TestGobCodecDecodeMissingValuesUsesEmptyMap(t *testing.T) {
	encoded, err := (GobCodec{}).Encode(time.Now().Add(time.Hour), nil)
	if err != nil {
		t.Fatal(err)
	}

	_, values, err := (GobCodec{}).Decode(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if values == nil || len(values) != 0 {
		t.Fatalf("got values %#v; expected an empty map", values)
	}
}
