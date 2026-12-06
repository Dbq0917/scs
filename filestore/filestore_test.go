package filestore

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io/ioutil"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func newTestStore(t *testing.T, directory string) *FileStore {
	t.Helper()
	store, err := NewWithCleanupInterval(directory, 0)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func mustCommit(t *testing.T, store *FileStore, token string, data []byte, expiry time.Time) {
	t.Helper()
	if err := store.Commit(token, data, expiry); err != nil {
		t.Fatal(err)
	}
}

func TestFileStoreCommitFindDelete(t *testing.T) {
	store := newTestStore(t, t.TempDir())
	expiry := time.Now().Add(time.Hour)

	mustCommit(t, store, "session_token", []byte("encoded_data"), expiry)

	data, found, err := store.Find("session_token")
	if err != nil {
		t.Fatalf("Find returned error: %v", err)
	}
	if !found {
		t.Fatal("session was not found")
	}
	if !bytes.Equal(data, []byte("encoded_data")) {
		t.Fatalf("got %q; expected %q", data, "encoded_data")
	}

	if err := store.Delete("session_token"); err != nil {
		t.Fatalf("Delete returned error: %v", err)
	}
	_, found, err = store.Find("session_token")
	if err != nil {
		t.Fatalf("Find after Delete returned error: %v", err)
	}
	if found {
		t.Fatal("session was found after Delete")
	}
}

func TestFileStoreCommitEmptyData(t *testing.T) {
	store := newTestStore(t, t.TempDir())
	mustCommit(t, store, "empty", []byte{}, time.Now().Add(time.Hour))

	data, found, err := store.Find("empty")
	if err != nil || !found {
		t.Fatalf("empty record was not found: found=%v err=%v", found, err)
	}
	if len(data) != 0 {
		t.Fatalf("got data %q; expected empty data", data)
	}
}

func TestFileStoreSharedDirectoryAcrossInstances(t *testing.T) {
	directory := t.TempDir()
	first := newTestStore(t, directory)
	second := newTestStore(t, directory)
	expiry := time.Now().Add(time.Hour)

	mustCommit(t, first, "shared", []byte("from-first"), expiry)

	data, found, err := second.Find("shared")
	if err != nil || !found {
		t.Fatalf("second instance did not find shared record: found=%v err=%v", found, err)
	}
	if string(data) != "from-first" {
		t.Fatalf("got %q; expected %q", data, "from-first")
	}

	mustCommit(t, second, "shared", []byte("from-second"), expiry)
	data, found, err = first.Find("shared")
	if err != nil || !found {
		t.Fatalf("first instance did not see update: found=%v err=%v", found, err)
	}
	if string(data) != "from-second" {
		t.Fatalf("got %q; expected %q", data, "from-second")
	}

	if err := first.Delete("shared"); err != nil {
		t.Fatal(err)
	}
	_, found, err = second.Find("shared")
	if err != nil || found {
		t.Fatalf("second instance still sees deleted record: found=%v err=%v", found, err)
	}
}

func TestFileStoreConcurrentCommitsLeaveCompleteRecord(t *testing.T) {
	directory := t.TempDir()
	first := newTestStore(t, directory)
	second := newTestStore(t, directory)
	expiry := time.Now().Add(time.Hour)

	payloads := [][]byte{
		[]byte("payload-one"),
		[]byte("payload-two"),
		[]byte("payload-three"),
		[]byte("payload-four"),
	}

	var wg sync.WaitGroup
	for i, payload := range payloads {
		wg.Add(1)
		store := first
		if i%2 == 1 {
			store = second
		}
		go func(store *FileStore, payload []byte) {
			defer wg.Done()
			if err := store.Commit("concurrent", payload, expiry); err != nil {
				t.Errorf("Commit returned error: %v", err)
			}
		}(store, payload)
	}
	wg.Wait()

	data, found, err := first.Find("concurrent")
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("concurrent record was not found")
	}

	complete := false
	for _, payload := range payloads {
		if bytes.Equal(data, payload) {
			complete = true
			break
		}
	}
	if !complete {
		t.Fatalf("found a torn record %q", data)
	}
}

func TestFileStoreTornCurrentRecordFallsBackToPrevious(t *testing.T) {
	directory := t.TempDir()
	store := newTestStore(t, directory)
	expiry := time.Now().Add(time.Hour)

	mustCommit(t, store, "torn", []byte("previous-complete"), expiry)
	mustCommit(t, store, "torn", []byte("new-complete"), expiry)

	path := store.Path("torn")
	if err := ioutil.WriteFile(path, []byte(`{"version":2,"checksum":"truncated`), 0600); err != nil {
		t.Fatal(err)
	}

	data, found, err := store.Find("torn")
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("previous usable record was not found")
	}
	if string(data) != "previous-complete" {
		t.Fatalf("got %q; expected previous complete record", data)
	}

	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("corrupt current record was not isolated: %v", err)
	}
	assertQuarantined(t, directory)
}

func TestFileStoreMissingCurrentRecordFallsBackToPrevious(t *testing.T) {
	store := newTestStore(t, t.TempDir())
	expiry := time.Now().Add(time.Hour)

	mustCommit(t, store, "interrupted", []byte("previous-complete"), expiry)
	mustCommit(t, store, "interrupted", []byte("new-complete"), expiry)

	path := store.Path("interrupted")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}

	data, found, err := store.Find("interrupted")
	if err != nil {
		t.Fatal(err)
	}
	if !found || string(data) != "previous-complete" {
		t.Fatalf("got found=%v data=%q; expected previous complete record", found, data)
	}
}

func TestFileStoreCorruptRecordIsQuarantinedAndReportedMissing(t *testing.T) {
	directory := t.TempDir()
	store := newTestStore(t, directory)
	path := store.Path("corrupt")
	if err := ioutil.WriteFile(path, []byte("not a session record"), 0600); err != nil {
		t.Fatal(err)
	}

	data, found, err := store.Find("corrupt")
	if err != nil {
		t.Fatalf("Find returned an error for a corrupt record: %v", err)
	}
	if found || data != nil {
		t.Fatalf("corrupt record was returned: found=%v data=%q", found, data)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("corrupt record was not removed from the active set: %v", err)
	}
	assertQuarantined(t, directory)
}

func TestFileStoreLegacyJSONDataIsReadable(t *testing.T) {
	store := newTestStore(t, t.TempDir())
	expiry := time.Now().Add(time.Hour).Format(time.RFC3339Nano)
	record := map[string]interface{}{
		"version": 1,
		"token":   "legacy",
		"data":    base64.StdEncoding.EncodeToString([]byte("legacy-data")),
		"expiry":  expiry,
	}
	writeJSONRecord(t, store.Path("legacy"), record)

	data, found, err := store.Find("legacy")
	if err != nil || !found {
		t.Fatalf("legacy record not found: found=%v err=%v", found, err)
	}
	if string(data) != "legacy-data" {
		t.Fatalf("got %q; expected %q", data, "legacy-data")
	}
}

func TestFileStoreLegacyJSONValuesAreReadable(t *testing.T) {
	store := newTestStore(t, t.TempDir())
	record := map[string]interface{}{
		"version": 1,
		"token":   "legacy-values",
		"values": map[string]interface{}{
			"nickname": "alice",
			"role":     "agent",
		},
		"expiry": time.Now().Add(time.Hour).Format(time.RFC3339Nano),
	}
	writeJSONRecord(t, store.Path("legacy-values"), record)

	data, found, err := store.Find("legacy-values")
	if err != nil || !found {
		t.Fatalf("legacy values record not found: found=%v err=%v", found, err)
	}
	_, values, err := decodeCodecPayload(data)
	if err != nil {
		t.Fatal(err)
	}
	if values["nickname"] != "alice" || values["role"] != "agent" {
		t.Fatalf("unexpected legacy values: %#v", values)
	}
}

func TestFileStoreLegacyRawCodecPayloadIsReadable(t *testing.T) {
	store := newTestStore(t, t.TempDir())
	payload, err := encodeCodecPayload(time.Now().Add(time.Hour), map[string]interface{}{
		"nickname": "raw",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := ioutil.WriteFile(store.Path("raw"), payload, 0600); err != nil {
		t.Fatal(err)
	}

	data, found, err := store.Find("raw")
	if err != nil || !found {
		t.Fatalf("raw legacy payload not found: found=%v err=%v", found, err)
	}
	if !bytes.Equal(data, payload) {
		t.Fatalf("got %q; expected original payload", data)
	}
}

func TestFileStoreLegacyRecordWithoutExpiryGetsDefaultLifetime(t *testing.T) {
	store := newTestStore(t, t.TempDir())
	store.DefaultLifetime = time.Hour
	record := map[string]interface{}{
		"version": 1,
		"token":   "legacy-no-expiry",
		"data":    base64.StdEncoding.EncodeToString([]byte("legacy-data")),
	}
	writeJSONRecord(t, store.Path("legacy-no-expiry"), record)

	data, found, err := store.Find("legacy-no-expiry")
	if err != nil || !found || string(data) != "legacy-data" {
		t.Fatalf("legacy record without expiry was not available: found=%v data=%q err=%v", found, data, err)
	}

	store.DefaultLifetime = time.Nanosecond
	time.Sleep(time.Millisecond)
	_, found, err = store.Find("legacy-no-expiry")
	if err != nil || found {
		t.Fatalf("legacy record did not use the default lifetime: found=%v err=%v", found, err)
	}
}

func TestFileStoreExpiredRecordIsRemovedByCleanup(t *testing.T) {
	directory := t.TempDir()
	store := newTestStore(t, directory)

	mustCommit(t, store, "expired", []byte("expired-data"), time.Now().Add(-time.Minute))

	_, found, err := store.Find("expired")
	if err != nil || found {
		t.Fatalf("expired record was returned: found=%v err=%v", found, err)
	}
	if err := store.Cleanup(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(store.Path("expired")); !os.IsNotExist(err) {
		t.Fatalf("expired record was not removed: %v", err)
	}
	if _, err := os.Stat(store.Path("expired") + previousSuffix); !os.IsNotExist(err) {
		t.Fatalf("expired previous record was not removed: %v", err)
	}
}

func TestFileStoreAllSkipsExpiredAndCorruptRecords(t *testing.T) {
	directory := t.TempDir()
	store := newTestStore(t, directory)
	expiry := time.Now().Add(time.Hour)

	mustCommit(t, store, "good-one", []byte("one"), expiry)
	mustCommit(t, store, "good-two", []byte("two"), expiry)
	mustCommit(t, store, "expired", []byte("old"), time.Now().Add(-time.Minute))

	if err := ioutil.WriteFile(store.Path("good-two"), []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}

	sessions, err := store.All()
	if err != nil {
		t.Fatal(err)
	}
	if len(sessions) != 1 {
		t.Fatalf("got %d active sessions; expected 1", len(sessions))
	}
	if string(sessions["good-one"]) != "one" {
		t.Fatalf("unexpected session data: %#v", sessions)
	}
	assertQuarantined(t, directory)
}

func TestFileStoreAllUsesPreviousVersionWhenCurrentIsCorrupt(t *testing.T) {
	directory := t.TempDir()
	store := newTestStore(t, directory)
	expiry := time.Now().Add(time.Hour)

	mustCommit(t, store, "fallback", []byte("previous-complete"), expiry)
	mustCommit(t, store, "fallback", []byte("new-complete"), expiry)
	if err := ioutil.WriteFile(store.Path("fallback"), []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}

	sessions, err := store.All()
	if err != nil {
		t.Fatal(err)
	}
	if string(sessions["fallback"]) != "previous-complete" {
		t.Fatalf("All did not use the previous complete record: %#v", sessions)
	}
	assertQuarantined(t, directory)
}

func TestFileStoreCleanupKeepsActivePreviousVersion(t *testing.T) {
	store := newTestStore(t, t.TempDir())
	expiry := time.Now().Add(time.Hour)

	mustCommit(t, store, "fallback", []byte("previous-complete"), expiry)
	mustCommit(t, store, "fallback", []byte("new-complete"), expiry)
	if err := ioutil.WriteFile(store.Path("fallback"), []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}

	if err := store.Cleanup(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(store.Path("fallback") + previousSuffix); err != nil {
		t.Fatalf("active previous record was removed: %v", err)
	}

	data, found, err := store.Find("fallback")
	if err != nil || !found || string(data) != "previous-complete" {
		t.Fatalf("previous record is no longer usable: found=%v data=%q err=%v", found, data, err)
	}
}

func TestFileStoreDeleteRemovesCurrentAndPrevious(t *testing.T) {
	store := newTestStore(t, t.TempDir())
	expiry := time.Now().Add(time.Hour)

	mustCommit(t, store, "delete-me", []byte("one"), expiry)
	mustCommit(t, store, "delete-me", []byte("two"), expiry)
	if err := store.Delete("delete-me"); err != nil {
		t.Fatal(err)
	}

	for _, path := range []string{store.Path("delete-me"), store.Path("delete-me") + previousSuffix} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("%s was not removed: %v", path, err)
		}
	}
}

func TestFileStorePathCannotEscapeDirectory(t *testing.T) {
	store := newTestStore(t, t.TempDir())
	path := store.Path("../../outside")
	if strings.Contains(path, "..") {
		t.Fatalf("path can escape the session directory: %s", path)
	}
}

func TestFileStoreStopCleanupIsIdempotent(t *testing.T) {
	store, err := NewWithCleanupInterval(t.TempDir(), 10*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	store.StopCleanup()
	store.StopCleanup()
}

func writeJSONRecord(t *testing.T, path string, value interface{}) {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := ioutil.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func assertQuarantined(t *testing.T, directory string) {
	t.Helper()
	entries, err := ioutil.ReadDir(filepath.Join(directory, corruptDirectory))
	if err != nil {
		t.Fatalf("corrupt directory was not created: %v", err)
	}
	if len(entries) == 0 {
		t.Fatal("corrupt record was not retained")
	}
}
