// Package filestore provides a session store backed by files in a shared
// directory.
//
// Unlike the in-memory store, the files can be read and written by several
// processes (for example, a rolling set of application instances) and survive
// process restarts. Every update is written to a temporary file, synced, and
// renamed into place while holding a cross-process lock. The previous complete
// record is kept alongside the current one so a torn or corrupt current record
// can fall back to the last usable version.
package filestore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/ioutil"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	sessionVersion   = 2
	sessionSuffix    = ".session"
	previousSuffix   = ".prev"
	temporaryPattern = ".session-*.tmp"
	corruptDirectory = "corrupt"
	lockFileName     = ".lock"
)

// FileStore is a session store which persists records in a directory. Multiple
// FileStore values, including values in different processes, may use the same
// directory concurrently.
type FileStore struct {
	// DefaultLifetime is used for legacy records which contain neither an
	// explicit expiry nor a deadline in their encoded value. It defaults to 24
	// hours. A non-positive value means such records have no expiry.
	DefaultLifetime time.Duration

	directory   string
	stopCleanup chan struct{}
	stopOnce    sync.Once
}

// Store is an alias for FileStore.
type Store = FileStore

// processLock serializes operations between FileStore values in this process.
// Cross-process serialization is provided by lockFile.
var processLock sync.Mutex

// New returns a FileStore using directory and starts a background cleanup
// goroutine which runs once a minute.
func New(directory string) (*FileStore, error) {
	return NewWithCleanupInterval(directory, time.Minute)
}

// NewStore is an alias for New.
func NewStore(directory string) (*FileStore, error) {
	return New(directory)
}

// NewWithCleanupInterval returns a FileStore using directory. cleanupInterval
// controls how often expired records are removed. Setting it to zero disables
// the background cleanup goroutine.
func NewWithCleanupInterval(directory string, cleanupInterval time.Duration) (*FileStore, error) {
	if directory == "" {
		return nil, errors.New("filestore: directory must not be empty")
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}

	s := &FileStore{
		DefaultLifetime: 24 * time.Hour,
		directory:       directory,
	}
	if cleanupInterval > 0 {
		s.stopCleanup = make(chan struct{})
		go s.startCleanup(cleanupInterval)
	}
	return s, nil
}

// Directory returns the directory used by the store.
func (s *FileStore) Directory() string {
	return s.directory
}

// Path returns the file path used for token. Tokens are hashed so an arbitrary
// or malicious token cannot escape the session directory.
func (s *FileStore) Path(token string) string {
	sum := sha256.Sum256([]byte(token))
	return filepath.Join(s.directory, hex.EncodeToString(sum[:])+sessionSuffix)
}

// Find returns the data for token. Expired records and records which cannot be
// decoded are reported as missing with a nil error. A corrupt record is moved
// to the corrupt subdirectory and the previous complete record is used when one
// is available.
func (s *FileStore) Find(token string) ([]byte, bool, error) {
	var data []byte
	var found bool

	err := s.withLock(func() error {
		rec, state, err := s.readTokenLocked(token)
		if err != nil || state != stateOK {
			return err
		}
		if !s.active(rec) {
			return nil
		}
		data = cloneBytes(rec.data)
		found = true
		return nil
	})

	return data, found, err
}

// FindCtx is the same as Find, except it takes a context.Context.
func (s *FileStore) FindCtx(ctx context.Context, token string) ([]byte, bool, error) {
	if err := ctxErr(ctx); err != nil {
		return nil, false, err
	}
	return s.Find(token)
}

// Commit adds or replaces the data for token. The current record is retained as
// the previous complete version until the new record has been synced and
// renamed into place.
func (s *FileStore) Commit(token string, b []byte, expiry time.Time) error {
	return s.withLock(func() error {
		path := s.Path(token)
		previous := path + previousSuffix

		_, state, err := s.readPath(path)
		if err != nil {
			return err
		}

		switch state {
		case stateOK:
			// Keep the last complete record. Removing first makes the
			// operation portable to filesystems where rename does not
			// replace an existing destination.
			if err := os.Remove(previous); err != nil && !os.IsNotExist(err) {
				return err
			}
			if err := os.Rename(path, previous); err != nil {
				return err
			}
			syncDirectory(s.directory)
		case stateCorrupt:
			if err := s.quarantineLocked(path); err != nil {
				return err
			}
		}

		record, err := marshalRecord(token, b, expiry)
		if err != nil {
			return err
		}
		return writeFileAtomic(path, record)
	})
}

// CommitCtx is the same as Commit, except it takes a context.Context.
func (s *FileStore) CommitCtx(ctx context.Context, token string, b []byte, expiry time.Time) error {
	if err := ctxErr(ctx); err != nil {
		return err
	}
	return s.Commit(token, b, expiry)
}

// Delete removes token and its previous version from the store.
func (s *FileStore) Delete(token string) error {
	return s.withLock(func() error {
		path := s.Path(token)
		for _, name := range []string{path, path + previousSuffix} {
			if err := os.Remove(name); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
		syncDirectory(s.directory)
		return nil
	})
}

// DeleteCtx is the same as Delete, except it takes a context.Context.
func (s *FileStore) DeleteCtx(ctx context.Context, token string) error {
	if err := ctxErr(ctx); err != nil {
		return err
	}
	return s.Delete(token)
}

// All returns all active sessions in the store. Corrupt records are isolated
// and are not included in the result.
func (s *FileStore) All() (map[string][]byte, error) {
	sessions := make(map[string][]byte)

	err := s.withLock(func() error {
		entries, err := ioutil.ReadDir(s.directory)
		if err != nil {
			return err
		}

		// First collect usable previous versions. They are used when the
		// current record is missing or corrupt.
		previous := make(map[string]decodedRecord)
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), previousSuffix) {
				continue
			}
			path := filepath.Join(s.directory, entry.Name())
			rec, state, err := s.readPath(path)
			if err != nil {
				return err
			}
			if state == stateCorrupt {
				if err := s.quarantineLocked(path); err != nil {
					return err
				}
				continue
			}
			if state == stateOK && s.active(rec) {
				previous[strings.TrimSuffix(path, previousSuffix)] = rec
			}
		}

		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), sessionSuffix) {
				continue
			}
			path := filepath.Join(s.directory, entry.Name())
			rec, state, err := s.readPath(path)
			if err != nil {
				return err
			}
			if state == stateCorrupt {
				if err := s.quarantineLocked(path); err != nil {
					return err
				}
				if fallback, ok := previous[path]; ok {
					addSession(sessions, entry.Name(), fallback)
				}
				delete(previous, path)
				continue
			}
			if state != stateOK || !s.active(rec) {
				delete(previous, path)
				continue
			}

			addSession(sessions, entry.Name(), rec)
			delete(previous, path)
		}

		// A missing current record with an active previous record means a
		// process was interrupted between the two renames.
		for path, rec := range previous {
			addSession(sessions, filepath.Base(path), rec)
		}
		return nil
	})

	return sessions, err
}

// AllCtx is the same as All, except it takes a context.Context.
func (s *FileStore) AllCtx(ctx context.Context) (map[string][]byte, error) {
	if err := ctxErr(ctx); err != nil {
		return nil, err
	}
	return s.All()
}

// Quarantine moves the record for token out of the active set. It is used by
// SessionManager when the stored bytes are not decodable by the configured
// codec. The record is retained in the corrupt subdirectory for diagnosis.
func (s *FileStore) Quarantine(token string) error {
	return s.withLock(func() error {
		path := s.Path(token)
		_, state, err := s.readPath(path)
		if err != nil {
			return err
		}
		if state == stateOK || state == stateCorrupt {
			return s.quarantineLocked(path)
		}

		previousPath := path + previousSuffix
		_, previousState, err := s.readPath(previousPath)
		if err != nil {
			return err
		}
		if previousState == stateOK || previousState == stateCorrupt {
			return s.quarantineLocked(previousPath)
		}
		return nil
	})
}

// Cleanup removes expired records and stale temporary files. Corrupt records
// are retained in the corrupt subdirectory.
func (s *FileStore) Cleanup() error {
	return s.withLock(func() error {
		entries, err := ioutil.ReadDir(s.directory)
		if err != nil {
			return err
		}

		now := time.Now()
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			name := entry.Name()
			path := filepath.Join(s.directory, name)

			switch {
			case strings.HasSuffix(name, previousSuffix):
				rec, state, err := s.readPath(path)
				if err != nil {
					return err
				}
				if state == stateCorrupt {
					if err := s.quarantineLocked(path); err != nil {
						return err
					}
					continue
				}
				if state == stateOK && !s.active(rec) {
					removeIfExists(path)
				}
			case strings.HasSuffix(name, sessionSuffix):
				rec, state, err := s.readPath(path)
				if err != nil {
					return err
				}
				if state == stateCorrupt {
					if err := s.quarantineLocked(path); err != nil {
						return err
					}
					continue
				}
				if state == stateOK && !s.active(rec) {
					removeIfExists(path)
					removeIfExists(path + previousSuffix)
				}
			case strings.HasPrefix(name, ".session-") && strings.HasSuffix(name, ".tmp"):
				if now.Sub(entry.ModTime()) > time.Hour {
					removeIfExists(path)
				}
			}
		}
		return nil
	})
}

// StopCleanup terminates the background cleanup goroutine. It is safe to call
// more than once.
func (s *FileStore) StopCleanup() {
	s.stopOnce.Do(func() {
		if s.stopCleanup != nil {
			close(s.stopCleanup)
		}
	})
}

func (s *FileStore) startCleanup(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := s.Cleanup(); err != nil {
				log.Printf("filestore: cleanup failed: %v", err)
			}
		case <-s.stopCleanup:
			return
		}
	}
}

func (s *FileStore) withLock(fn func() error) error {
	if err := os.MkdirAll(s.directory, 0700); err != nil {
		return err
	}

	processLock.Lock()
	defer processLock.Unlock()

	lock, err := os.OpenFile(filepath.Join(s.directory, lockFileName), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()

	if err := lockFile(lock); err != nil {
		return err
	}
	defer unlockFile(lock)

	return fn()
}

func (s *FileStore) readTokenLocked(token string) (decodedRecord, fileState, error) {
	path := s.Path(token)
	rec, state, err := s.readPath(path)
	if err != nil {
		return decodedRecord{}, state, err
	}

	switch state {
	case stateOK:
		if rec.token == "" {
			rec.token = token
		}
		return rec, stateOK, nil
	case stateCorrupt:
		if err := s.quarantineLocked(path); err != nil {
			return decodedRecord{}, state, err
		}
	}

	// If a process died between moving the current record to .prev and
	// installing the new record, .prev is the last complete version. Use it
	// instead of dropping the session.
	previousPath := path + previousSuffix
	previous, previousState, err := s.readPath(previousPath)
	if err != nil {
		return decodedRecord{}, previousState, err
	}
	if previousState == stateCorrupt {
		if err := s.quarantineLocked(previousPath); err != nil {
			return decodedRecord{}, previousState, err
		}
		return decodedRecord{}, stateMissing, nil
	}
	if previousState == stateOK {
		if previous.token == "" {
			previous.token = token
		}
		return previous, stateOK, nil
	}

	return decodedRecord{}, stateMissing, nil
}

func (s *FileStore) active(rec decodedRecord) bool {
	expiry := s.effectiveExpiry(rec)
	return expiry.IsZero() || expiry.After(time.Now())
}

func (s *FileStore) effectiveExpiry(rec decodedRecord) time.Time {
	if rec.hasExpiry {
		return rec.expiry
	}
	if !rec.deadline.IsZero() {
		return rec.deadline
	}
	if deadline, _, err := decodeCodecPayload(rec.data); err == nil && !deadline.IsZero() {
		return deadline
	}
	if s.DefaultLifetime > 0 && !rec.updatedAt.IsZero() {
		return rec.updatedAt.Add(s.DefaultLifetime)
	}
	return time.Time{}
}

func (s *FileStore) quarantineLocked(path string) error {
	if _, err := os.Stat(path); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	dir := filepath.Join(s.directory, corruptDirectory)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	name := filepath.Base(path) + "." + strconv.FormatInt(time.Now().UnixNano(), 10)
	if err := os.Rename(path, filepath.Join(dir, name)); err != nil {
		return err
	}
	syncDirectory(s.directory)
	return nil
}

type fileState int

const (
	stateMissing fileState = iota
	stateOK
	stateCorrupt
)

type decodedRecord struct {
	token     string
	data      []byte
	expiry    time.Time
	hasExpiry bool
	deadline  time.Time
	updatedAt time.Time
}

type diskRecord struct {
	Version   int    `json:"version"`
	Token     string `json:"token,omitempty"`
	Expiry    int64  `json:"expiry,omitempty"`
	UpdatedAt int64  `json:"updated_at,omitempty"`
	Checksum  string `json:"checksum,omitempty"`
	Data      []byte `json:"data"`
}

type codecPayload struct {
	Deadline time.Time
	Values   map[string]interface{}
}

type legacyGobRecord struct {
	Version    int
	Token      string
	Data       []byte
	Object     []byte
	Values     map[string]interface{}
	Expiry     time.Time
	Deadline   time.Time
	Expiration int64
}

func marshalRecord(token string, data []byte, expiry time.Time) ([]byte, error) {
	var expiryNanos int64
	if !expiry.IsZero() {
		expiryNanos = expiry.UnixNano()
	}
	record := diskRecord{
		Version:   sessionVersion,
		Token:     token,
		Expiry:    expiryNanos,
		UpdatedAt: time.Now().UnixNano(),
		Data:      data,
	}
	record.Checksum = recordChecksum(record)
	return json.Marshal(record)
}

func recordChecksum(record diskRecord) string {
	sum := sha256.New()
	fmt.Fprintf(sum, "%d\n%s\n%d\n", record.Version, record.Token, record.Expiry)
	sum.Write(record.Data)
	return hex.EncodeToString(sum.Sum(nil))
}

func (s *FileStore) readPath(path string) (decodedRecord, fileState, error) {
	data, err := ioutil.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return decodedRecord{}, stateMissing, nil
		}
		return decodedRecord{}, stateMissing, err
	}

	info, err := os.Stat(path)
	if err != nil {
		return decodedRecord{}, stateMissing, err
	}

	if len(data) == 0 {
		return decodedRecord{}, stateCorrupt, nil
	}

	if record, parsed, valid := decodeJSONRecord(data, info.ModTime()); parsed {
		if !valid {
			return decodedRecord{}, stateCorrupt, nil
		}
		return record, stateOK, nil
	}

	if record, ok := decodeGobRecord(data, info.ModTime()); ok {
		return record, stateOK, nil
	}

	return decodedRecord{}, stateCorrupt, nil
}

func decodeJSONRecord(data []byte, modTime time.Time) (decodedRecord, bool, bool) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return decodedRecord{}, false, false
	}

	version := intField(raw, "version")
	if version >= sessionVersion {
		var record diskRecord
		if err := json.Unmarshal(data, &record); err != nil {
			return decodedRecord{}, true, false
		}
		if record.Token == "" || record.Checksum == "" {
			return decodedRecord{}, true, false
		}
		if _, ok := raw["data"]; !ok {
			return decodedRecord{}, true, false
		}
		if recordChecksum(record) != record.Checksum {
			return decodedRecord{}, true, false
		}
		decoded := decodedRecord{
			token:     record.Token,
			data:      record.Data,
			updatedAt: modTime,
		}
		if record.Expiry != 0 {
			decoded.expiry = normalizeUnixTime(record.Expiry)
			decoded.hasExpiry = true
		} else if record.UpdatedAt != 0 {
			decoded.updatedAt = normalizeUnixTime(record.UpdatedAt)
		}
		return decoded, true, true
	}

	decoded, ok := decodeLegacyJSONRecord(raw, modTime)
	return decoded, true, ok
}

func decodeLegacyJSONRecord(raw map[string]json.RawMessage, modTime time.Time) (decodedRecord, bool) {
	decoded := decodedRecord{
		token:     stringField(raw, "token", "id"),
		updatedAt: modTime,
	}

	if deadline, ok := timeField(raw, "deadline"); ok {
		decoded.deadline = deadline
	}
	if expiry, ok := timeField(raw, "expiry", "expiration", "expires_at"); ok {
		decoded.expiry = expiry
		decoded.hasExpiry = true
	}

	if data, ok := bytesField(raw, "data", "object"); ok {
		decoded.data = data
		return decoded, len(data) > 0
	}

	if values, ok := valuesField(raw); ok && values != nil {
		encoded, err := encodeCodecPayload(legacyDeadline(decoded), values)
		if err != nil {
			return decodedRecord{}, false
		}
		decoded.data = encoded
		return decoded, true
	}

	// Some very old stores wrote the session values directly as a JSON
	// object. Treat the remaining non-metadata keys as values.
	values := make(map[string]interface{})
	for key, value := range raw {
		if isMetadataField(key) {
			continue
		}
		var decodedValue interface{}
		if err := json.Unmarshal(value, &decodedValue); err != nil {
			return decodedRecord{}, false
		}
		values[key] = decodedValue
	}
	if len(values) == 0 {
		return decodedRecord{}, false
	}
	encoded, err := encodeCodecPayload(legacyDeadline(decoded), values)
	if err != nil {
		return decodedRecord{}, false
	}
	decoded.data = encoded
	return decoded, true
}

func legacyDeadline(record decodedRecord) time.Time {
	if !record.deadline.IsZero() {
		return record.deadline
	}
	if record.hasExpiry {
		return record.expiry
	}
	return time.Time{}
}

func decodeGobRecord(data []byte, modTime time.Time) (decodedRecord, bool) {
	var payload codecPayload
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&payload); err == nil &&
		(payload.Values != nil || !payload.Deadline.IsZero()) {
		return decodedRecord{
			data:      data,
			deadline:  payload.Deadline,
			updatedAt: modTime,
		}, true
	}

	var values map[string]interface{}
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&values); err == nil && values != nil {
		return decodedRecord{
			data:      data,
			updatedAt: modTime,
		}, true
	}

	var legacy legacyGobRecord
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&legacy); err != nil {
		return decodedRecord{}, false
	}

	decoded := decodedRecord{
		token:     legacy.Token,
		deadline:  legacy.Deadline,
		updatedAt: modTime,
	}
	if legacy.Expiry.IsZero() && legacy.Expiration != 0 {
		decoded.expiry = normalizeUnixTime(legacy.Expiration)
	} else {
		decoded.expiry = legacy.Expiry
	}
	decoded.hasExpiry = !decoded.expiry.IsZero()

	if len(legacy.Data) > 0 {
		decoded.data = legacy.Data
	} else if len(legacy.Object) > 0 {
		decoded.data = legacy.Object
	} else if legacy.Values != nil {
		encoded, err := encodeCodecPayload(decoded.deadline, legacy.Values)
		if err != nil {
			return decodedRecord{}, false
		}
		decoded.data = encoded
	}

	return decoded, len(decoded.data) > 0
}

func decodeCodecPayload(data []byte) (time.Time, map[string]interface{}, error) {
	var payload codecPayload
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&payload); err == nil {
		return payload.Deadline, payload.Values, nil
	}
	return time.Time{}, nil, errors.New("filestore: payload is not a gob session record")
}

func encodeCodecPayload(deadline time.Time, values map[string]interface{}) ([]byte, error) {
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(&codecPayload{
		Deadline: deadline,
		Values:   values,
	}); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := ioutil.TempFile(dir, temporaryPattern)
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		tmp.Close()
		os.Remove(tmpName)
	}

	if err := tmp.Chmod(0600); err != nil {
		cleanup()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		os.Remove(tmpName)
		return err
	}

	syncDirectory(dir)
	return nil
}

func syncDirectory(dir string) {
	directory, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = directory.Sync()
	_ = directory.Close()
}

func removeIfExists(path string) {
	_ = os.Remove(path)
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func ctxErr(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

func tokenFromFileName(name string) string {
	return strings.TrimSuffix(name, sessionSuffix)
}

func addSession(sessions map[string][]byte, fileName string, rec decodedRecord) {
	token := rec.token
	if token == "" {
		token = tokenFromFileName(strings.TrimSuffix(fileName, previousSuffix))
	}
	if token == "" {
		return
	}
	sessions[token] = cloneBytes(rec.data)
}

func intField(raw map[string]json.RawMessage, key string) int {
	value, ok := raw[key]
	if !ok {
		return 0
	}
	var number int
	if err := json.Unmarshal(value, &number); err == nil {
		return number
	}
	var text string
	if err := json.Unmarshal(value, &text); err == nil {
		number, _ = strconv.Atoi(text)
	}
	return number
}

func stringField(raw map[string]json.RawMessage, keys ...string) string {
	for _, key := range keys {
		value, ok := raw[key]
		if !ok {
			continue
		}
		var text string
		if err := json.Unmarshal(value, &text); err == nil {
			return text
		}
	}
	return ""
}

func bytesField(raw map[string]json.RawMessage, keys ...string) ([]byte, bool) {
	for _, key := range keys {
		value, ok := raw[key]
		if !ok {
			continue
		}
		var data []byte
		if err := json.Unmarshal(value, &data); err == nil {
			return data, true
		}
		var text string
		if err := json.Unmarshal(value, &text); err == nil {
			if data, err := base64.StdEncoding.DecodeString(text); err == nil {
				return data, true
			}
			if data, err := base64.RawStdEncoding.DecodeString(text); err == nil {
				return data, true
			}
			return []byte(text), true
		}
	}
	return nil, false
}

func timeField(raw map[string]json.RawMessage, keys ...string) (time.Time, bool) {
	for _, key := range keys {
		value, ok := raw[key]
		if !ok {
			continue
		}
		var text string
		if err := json.Unmarshal(value, &text); err == nil {
			if parsed, err := time.Parse(time.RFC3339Nano, text); err == nil {
				return parsed, true
			}
		}
		var number int64
		if err := json.Unmarshal(value, &number); err == nil && number != 0 {
			return normalizeUnixTime(number), true
		}
	}
	return time.Time{}, false
}

func valuesField(raw map[string]json.RawMessage) (map[string]interface{}, bool) {
	value, ok := raw["values"]
	if !ok {
		return nil, false
	}
	var values map[string]interface{}
	if err := json.Unmarshal(value, &values); err != nil {
		return nil, false
	}
	return values, true
}

func normalizeUnixTime(value int64) time.Time {
	if value <= 0 {
		return time.Time{}
	}
	switch {
	case value < 1e11:
		return time.Unix(value, 0)
	case value < 1e14:
		return time.Unix(0, value*int64(time.Millisecond))
	case value < 1e17:
		return time.Unix(0, value*int64(time.Microsecond))
	default:
		return time.Unix(0, value)
	}
}

func isMetadataField(key string) bool {
	switch key {
	case "version", "token", "id", "data", "object", "values", "expiry",
		"expiration", "expires_at", "deadline", "checksum", "updated_at":
		return true
	default:
		return false
	}
}
