// Package directpost is the durable idempotency ledger for direct messages a
// provider sends with PostAgentMessage's direct_user_id target.
//
// An approval direct message must never be delivered twice and must never be
// silently re-sent once its outcome is in doubt. The in-memory post ledger
// cannot promise that across a restart, and Feishu only deduplicates a
// message UUID for one hour. So botd records the intent here, durably,
// before it calls Feishu, and keeps the record after the send: a restarted
// daemon then still knows the operation was attempted, when, and with what
// content, and either replays its receipt or refuses to send it again.
//
// The snapshot holds no Feishu identifiers and no operation ids in the
// clear: each record is keyed by a domain-separated digest of provider and
// operation id, and stores only the content fingerprint, the app alias,
// timestamps, and the provider-safe refs of a completed send.
package directpost

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// FileName is the ledger snapshot under botd's configured state dir.
const FileName = "agent-direct-posts.json"

const snapshotVersion = 1

// State is how far one direct send got.
type State string

const (
	// Attempting: the intent is recorded and Feishu may have been called, so
	// the message may exist. Only a definitive rejection of the very first
	// attempt removes such a record; otherwise it stays until the send is
	// confirmed or the record expires, and the operation can only be retried
	// with the same content inside the safe window.
	Attempting State = "attempting"
	// Complete: Feishu accepted the message and its ownership was recorded.
	Complete State = "complete"
)

// Record is one operation's durable state.
type Record struct {
	Fingerprint string
	AppAlias    string
	State       State
	// FirstAttempt is when the intent was first recorded, before any Feishu
	// call; it anchors the safe retry window conservatively.
	FirstAttempt time.Time
	MessageRef   string // provider-safe, set when Complete
	ThreadRef    string // provider-safe, set when Complete
	ExpiresAt    time.Time
}

type snapshotRecord struct {
	Key          string `json:"key"`
	Fingerprint  string `json:"fingerprint"`
	AppAlias     string `json:"app"`
	State        State  `json:"state"`
	FirstAttempt int64  `json:"first_attempt_unix_ms"`
	MessageRef   string `json:"message_ref,omitempty"`
	ThreadRef    string `json:"thread_ref,omitempty"`
	ExpiresAt    int64  `json:"expires_at_unix"`
}

type snapshot struct {
	Version int              `json:"version"`
	Records []snapshotRecord `json:"records"`
}

// Store is a mutex-serialized, atomic JSON snapshot, like the ownership
// store: one small write per direct send attempt.
type Store struct {
	mu        sync.Mutex
	dir       string
	retention time.Duration
	records   map[string]Record
}

// Open creates stateDir when necessary and loads the current snapshot. A
// malformed or unknown-version snapshot fails closed: forgetting attempted
// sends would let a restart deliver an approval twice.
func Open(stateDir string, retention time.Duration) (*Store, error) {
	stateDir = strings.TrimSpace(stateDir)
	if stateDir == "" {
		return nil, errors.New("direct post state directory is required")
	}
	if retention <= 0 {
		return nil, errors.New("direct post retention must be positive")
	}
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		return nil, fmt.Errorf("prepare direct post state directory: %w", err)
	}
	store := &Store{dir: stateDir, retention: retention, records: make(map[string]Record)}
	if err := store.load(); err != nil {
		return nil, err
	}
	return store, nil
}

// Key derives the opaque record key for one provider operation.
func Key(provider, operationID string) string {
	sum := sha256.Sum256([]byte("feishu-botd/direct-post/v1\x00" + strings.TrimSpace(provider) + "\x00" + strings.TrimSpace(operationID)))
	return hex.EncodeToString(sum[:])
}

// Get returns the unexpired record for provider/operationID.
func (s *Store) Get(provider, operationID string, now time.Time) (Record, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.records[Key(provider, operationID)]
	if !ok || !now.Before(record.ExpiresAt) {
		return Record{}, false, nil
	}
	return record, true, nil
}

// Put durably records rec, refreshing its retention from now. Nothing is
// visible to Get until the snapshot is on disk.
func (s *Store) Put(provider, operationID string, rec Record, now time.Time) error {
	if rec.Fingerprint == "" || rec.AppAlias == "" || rec.FirstAttempt.IsZero() ||
		(rec.State != Attempting && rec.State != Complete) {
		return errors.New("direct post record is incomplete")
	}
	if rec.State == Complete && rec.MessageRef == "" {
		return errors.New("complete direct post record needs a message ref")
	}
	rec.ExpiresAt = now.Add(s.retention)
	s.mu.Lock()
	defer s.mu.Unlock()
	key := Key(provider, operationID)
	previous, existed := s.records[key]
	s.records[key] = rec
	s.pruneLocked(now)
	if err := s.persistLocked(); err != nil {
		if existed {
			s.records[key] = previous
		} else {
			delete(s.records, key)
		}
		return err
	}
	return nil
}

// Delete forgets a record whose send definitively never happened, so a
// corrected request may reuse the operation id.
func (s *Store) Delete(provider, operationID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := Key(provider, operationID)
	previous, existed := s.records[key]
	if !existed {
		return nil
	}
	delete(s.records, key)
	if err := s.persistLocked(); err != nil {
		s.records[key] = previous
		return err
	}
	return nil
}

func (s *Store) pruneLocked(now time.Time) {
	for key, record := range s.records {
		if !now.Before(record.ExpiresAt) {
			delete(s.records, key)
		}
	}
}

func (s *Store) load() error {
	file, err := os.Open(filepath.Join(s.dir, FileName))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open direct post snapshot: %w", err)
	}
	defer file.Close()
	var value snapshot
	decoder := json.NewDecoder(io.LimitReader(file, 8<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&value); err != nil {
		return fmt.Errorf("decode direct post snapshot: %w", err)
	}
	if value.Version != snapshotVersion {
		return fmt.Errorf("unsupported direct post snapshot version %d", value.Version)
	}
	for _, item := range value.Records {
		if item.Key == "" || item.Fingerprint == "" || item.AppAlias == "" || item.FirstAttempt <= 0 || item.ExpiresAt <= 0 ||
			(item.State != Attempting && item.State != Complete) || (item.State == Complete && item.MessageRef == "") {
			return errors.New("direct post snapshot contains an invalid record")
		}
		s.records[item.Key] = Record{
			Fingerprint:  item.Fingerprint,
			AppAlias:     item.AppAlias,
			State:        item.State,
			FirstAttempt: time.UnixMilli(item.FirstAttempt),
			MessageRef:   item.MessageRef,
			ThreadRef:    item.ThreadRef,
			ExpiresAt:    time.Unix(item.ExpiresAt, 0),
		}
	}
	return nil
}

func (s *Store) persistLocked() error {
	records := make([]snapshotRecord, 0, len(s.records))
	for key, record := range s.records {
		records = append(records, snapshotRecord{
			Key:          key,
			Fingerprint:  record.Fingerprint,
			AppAlias:     record.AppAlias,
			State:        record.State,
			FirstAttempt: record.FirstAttempt.UnixMilli(),
			MessageRef:   record.MessageRef,
			ThreadRef:    record.ThreadRef,
			ExpiresAt:    record.ExpiresAt.Unix(),
		})
	}
	sort.Slice(records, func(i, j int) bool { return records[i].Key < records[j].Key })
	value := snapshot{Version: snapshotVersion, Records: records}

	temp, err := os.CreateTemp(s.dir, ".agent-direct-posts-*")
	if err != nil {
		return fmt.Errorf("create direct post snapshot: %w", err)
	}
	tempName := temp.Name()
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(tempName)
		}
	}()
	if err := temp.Chmod(0o600); err != nil {
		_ = temp.Close()
		return fmt.Errorf("secure direct post snapshot: %w", err)
	}
	if err := json.NewEncoder(temp).Encode(&value); err != nil {
		_ = temp.Close()
		return fmt.Errorf("encode direct post snapshot: %w", err)
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return fmt.Errorf("sync direct post snapshot: %w", err)
	}
	if err := temp.Close(); err != nil {
		return fmt.Errorf("close direct post snapshot: %w", err)
	}
	if err := os.Rename(tempName, filepath.Join(s.dir, FileName)); err != nil {
		return fmt.Errorf("replace direct post snapshot: %w", err)
	}
	directory, err := os.Open(s.dir)
	if err != nil {
		return fmt.Errorf("open direct post state directory for sync: %w", err)
	}
	syncErr := directory.Sync()
	closeErr := directory.Close()
	if syncErr != nil {
		return fmt.Errorf("sync direct post state directory: %w", syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close direct post state directory: %w", closeErr)
	}
	committed = true
	return nil
}
