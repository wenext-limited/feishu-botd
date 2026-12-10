package directpost

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func attempting(now time.Time) Record {
	return Record{Fingerprint: "fp1", AppAlias: "support", State: Attempting, FirstAttempt: now}
}

func TestStoreSurvivesReopenWithoutClearIdentifiers(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	store, err := Open(dir, 7*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put("approvals", "op-secret-name", attempting(now), now); err != nil {
		t.Fatal(err)
	}
	complete := attempting(now)
	complete.State, complete.MessageRef = Complete, "msgref_abc"
	if err := store.Put("approvals", "op-done", complete, now); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, 7*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	got, found, err := reopened.Get("approvals", "op-secret-name", now)
	if err != nil || !found || got.State != Attempting || got.Fingerprint != "fp1" || got.AppAlias != "support" ||
		got.FirstAttempt.UnixMilli() != now.UnixMilli() {
		t.Fatalf("reloaded attempting = %#v found=%v err=%v", got, found, err)
	}
	done, found, _ := reopened.Get("approvals", "op-done", now)
	if !found || done.State != Complete || done.MessageRef != "msgref_abc" {
		t.Fatalf("reloaded complete = %#v", done)
	}
	if _, found, _ := reopened.Get("other-provider", "op-done", now); found {
		t.Fatal("records are scoped by provider")
	}

	raw, err := os.ReadFile(filepath.Join(dir, FileName))
	if err != nil {
		t.Fatal(err)
	}
	for _, clear := range []string{"op-secret-name", "op-done", "approvals"} {
		if strings.Contains(string(raw), clear) {
			t.Fatalf("snapshot holds %q in the clear: %s", clear, raw)
		}
	}
	info, err := os.Stat(filepath.Join(dir, FileName))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("snapshot mode = %v err=%v, want 0600", info.Mode().Perm(), err)
	}
}

func TestStoreExpiresRecordsAfterRetention(t *testing.T) {
	now := time.Now()
	store, err := Open(t.TempDir(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put("p", "op", attempting(now), now); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := store.Get("p", "op", now.Add(59*time.Minute)); !found {
		t.Fatal("record expired early")
	}
	if _, found, _ := store.Get("p", "op", now.Add(time.Hour)); found {
		t.Fatal("record outlived its retention")
	}
}

func TestStoreDeleteForgetsOnlyThatOperation(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	store, _ := Open(dir, time.Hour)
	_ = store.Put("p", "a", attempting(now), now)
	_ = store.Put("p", "b", attempting(now), now)
	if err := store.Delete("p", "a"); err != nil {
		t.Fatal(err)
	}
	reopened, _ := Open(dir, time.Hour)
	if _, found, _ := reopened.Get("p", "a", now); found {
		t.Fatal("deleted record came back")
	}
	if _, found, _ := reopened.Get("p", "b", now); !found {
		t.Fatal("unrelated record was lost")
	}
}

func TestStoreFailsClosedOnACorruptSnapshot(t *testing.T) {
	for name, body := range map[string]string{
		"garbage":         "{not json",
		"unknown version": `{"version":9,"records":[]}`,
		"unknown field":   `{"version":1,"records":[],"extra":true}`,
		"incomplete":      `{"version":1,"records":[{"key":"k","fingerprint":"","app":"a","state":"attempting","first_attempt_unix_ms":1,"expires_at_unix":9999999999}]}`,
		"bad state":       `{"version":1,"records":[{"key":"k","fingerprint":"f","app":"a","state":"sent","first_attempt_unix_ms":1,"expires_at_unix":9999999999}]}`,
		"complete no ref": `{"version":1,"records":[{"key":"k","fingerprint":"f","app":"a","state":"complete","first_attempt_unix_ms":1,"expires_at_unix":9999999999}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, FileName), []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := Open(dir, time.Hour); err == nil {
				t.Fatal("a corrupt ledger must fail closed, not start empty")
			}
		})
	}
}

func TestStorePutFailureLeavesNoVisibleRecord(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	dir := t.TempDir()
	now := time.Now()
	store, err := Open(dir, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	if err := store.Put("p", "op", attempting(now), now); err == nil {
		t.Fatal("Put succeeded on a read-only state dir")
	}
	if _, found, _ := store.Get("p", "op", now); found {
		t.Fatal("a record that is not on disk became visible")
	}
}

func TestStoreRejectsIncompleteRecords(t *testing.T) {
	now := time.Now()
	store, _ := Open(t.TempDir(), time.Hour)
	for name, rec := range map[string]Record{
		"no fingerprint":  {AppAlias: "a", State: Attempting, FirstAttempt: now},
		"no app":          {Fingerprint: "f", State: Attempting, FirstAttempt: now},
		"no time":         {Fingerprint: "f", AppAlias: "a", State: Attempting},
		"bad state":       {Fingerprint: "f", AppAlias: "a", State: "sent", FirstAttempt: now},
		"complete no ref": {Fingerprint: "f", AppAlias: "a", State: Complete, FirstAttempt: now},
	} {
		if err := store.Put("p", name, rec, now); err == nil {
			t.Fatalf("%s: incomplete record accepted", name)
		}
	}
}
