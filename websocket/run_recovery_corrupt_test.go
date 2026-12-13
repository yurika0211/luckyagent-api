package websocket

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// realLayoutSession writes through the real writer. The first CreateRun
// checkpoints, so the snapshot holds sequence 1 and the journal starts at 2.
func realLayoutSession(t *testing.T, root string) *RunStore {
	t.Helper()
	store := NewRunStore(root)
	if _, _, err := store.CreateRun(testRun("s", "run")); err != nil {
		t.Fatal(err)
	}
	if err := store.UpdateRun("s", "run", func(run *RunRecord) { run.State = "running" }); err != nil {
		t.Fatal(err)
	}
	return store
}

func quarantined(t *testing.T, root string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(root, "*.corrupt-*"))
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestRecoveryJournalStartingAfterCorruptSnapshotIsAccepted(t *testing.T) {
	store := realLayoutSession(t, t.TempDir())
	if raw, _ := os.ReadFile(store.sessionPath("s", "jsonl")); len(raw) == 0 {
		t.Fatal("expected the real writer to leave later mutations in the journal")
	}
	if err := os.WriteFile(store.sessionPath("s", "json"), []byte(`{"session_id":"s","last_seq`), 0o600); err != nil {
		t.Fatal(err)
	}
	runs := NewRunStore(store.root).Restoreable()
	if len(runs) != 1 || runs[0].ID != "run" || runs[0].State != "running" {
		t.Fatalf("journal after a lost snapshot prefix was dropped: %#v", runs)
	}
}

func TestRecoveryJournalGapAfterCorruptSnapshotStillSkipsSession(t *testing.T) {
	store := realLayoutSession(t, t.TempDir())
	if err := store.UpdateRun("s", "run", func(run *RunRecord) { run.State = "running" }); err != nil {
		t.Fatal(err)
	}
	path := store.sessionPath("s", "jsonl")
	raw, _ := os.ReadFile(path)
	lines := splitLines(raw)
	if len(lines) != 2 {
		t.Fatalf("journal lines=%d", len(lines))
	}
	// Drop the first journal row: the remaining row no longer follows the prefix.
	// A gap inside the journal itself must still be treated as damage.
	gapped := append(append([]byte(nil), lines[0]...), []byte(`{"version":1,"session_id":"s","sequence":9,"run":{"id":"run","session_id":"s","state":"running"}}`+"\n")...)
	if err := os.WriteFile(path, gapped, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(store.sessionPath("s", "json"), []byte(`{`), 0o600); err != nil {
		t.Fatal(err)
	}
	if runs := NewRunStore(store.root).Restoreable(); len(runs) != 0 {
		t.Fatalf("gapped journal was restored: %#v", runs)
	}
}

func splitLines(raw []byte) [][]byte {
	var lines [][]byte
	start := 0
	for i, b := range raw {
		if b == '\n' {
			lines = append(lines, raw[start:i+1])
			start = i + 1
		}
	}
	return lines
}

func TestRecoveryQuarantinesCorruptSnapshotSoSessionWorksAgain(t *testing.T) {
	for _, withJournal := range []bool{true, false} {
		name := "snapshot-only"
		if withJournal {
			name = "with-journal"
		}
		t.Run(name, func(t *testing.T) {
			var store *RunStore
			if withJournal {
				store = realLayoutSession(t, t.TempDir())
			} else {
				store = NewRunStore(t.TempDir())
				if _, _, err := store.CreateRun(testRun("s", "run")); err != nil {
					t.Fatal(err)
				}
			}
			snapshot := store.sessionPath("s", "json")
			corrupt := []byte(`{"session_id":`)
			if err := os.WriteFile(snapshot, corrupt, 0o600); err != nil {
				t.Fatal(err)
			}
			// Before the fix this session fails every CreateRun with the load error.
			if _, _, err := NewRunStore(store.root).CreateRun(testRun("s", "other")); err == nil {
				t.Fatal("precondition: a lazy load of the corrupt snapshot should fail")
			}

			restarted := NewRunStore(store.root)
			restarted.Restoreable()
			if _, err := os.Stat(snapshot); !os.IsNotExist(err) {
				t.Fatalf("corrupt snapshot was left in place: %v", err)
			}
			files := quarantined(t, store.root)
			if len(files) != 1 {
				t.Fatalf("quarantine files=%v", files)
			}
			if kept, _ := os.ReadFile(files[0]); string(kept) != string(corrupt) {
				t.Fatalf("quarantined file lost its bytes: %q", kept)
			}
			if _, _, err := restarted.CreateRun(testRun("s", "other")); err != nil {
				t.Fatalf("session still fails after quarantine: %v", err)
			}
			if err := restarted.UpdateRun("s", "other", func(run *RunRecord) { run.State = "completed" }); err != nil {
				t.Fatalf("update after quarantine: %v", err)
			}
			// The session is persisted again and a second scan stays quiet.
			again := NewRunStore(store.root)
			again.Restoreable()
			if files := quarantined(t, store.root); len(files) != 1 {
				t.Fatalf("second scan quarantined more files: %v", files)
			}
			if got, ok, err := again.GetRun("s", "other"); err != nil || !ok || got.State != "completed" {
				t.Fatalf("run not durable after recovery: %#v %v %v", got, ok, err)
			}
		})
	}
}

func TestRecoveryQuarantinedSessionStaysRestoreableAcrossRestarts(t *testing.T) {
	store := realLayoutSession(t, t.TempDir())
	if err := os.WriteFile(store.sessionPath("s", "json"), []byte(`{"session_id":`), 0o600); err != nil {
		t.Fatal(err)
	}
	// The session is not touched between restarts, so its journal stays the
	// only file: the second scan must see the same run as the first.
	for i := 0; i < 2; i++ {
		runs := NewRunStore(store.root).Restoreable()
		if len(runs) != 1 || runs[0].ID != "run" || runs[0].State != "running" {
			t.Fatalf("scan %d: %#v", i, runs)
		}
	}
	if files := quarantined(t, store.root); len(files) != 1 {
		t.Fatalf("quarantine files=%v", files)
	}
}

func TestRecoveryEmptySnapshotIsCorruptButEmptyJournalIsNot(t *testing.T) {
	store := NewRunStore(t.TempDir())
	if _, _, err := store.CreateRun(testRun("s", "run")); err != nil {
		t.Fatal(err)
	}
	// After a checkpoint the journal is legitimately empty.
	if raw, _ := os.ReadFile(store.sessionPath("s", "jsonl")); len(raw) != 0 {
		t.Fatalf("journal not rotated: %q", raw)
	}
	runs, err := NewRunStore(store.root).RestoreableWithError()
	if err != nil || len(runs) != 1 || len(quarantined(t, store.root)) != 0 {
		t.Fatalf("empty journal disturbed recovery: %#v %v %v", runs, err, quarantined(t, store.root))
	}

	if err := os.WriteFile(store.sessionPath("s", "json"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if runs, err := NewRunStore(store.root).RestoreableWithError(); err != nil || len(runs) != 0 {
		t.Fatalf("empty snapshot: %#v %v", runs, err)
	}
	if files := quarantined(t, store.root); len(files) != 1 {
		t.Fatalf("empty snapshot was not quarantined: %v", files)
	}
	if _, _, err := NewRunStore(store.root).CreateRun(testRun("s", "again")); err != nil {
		t.Fatalf("session still fails after an empty snapshot: %v", err)
	}
}

func TestRecoveryIOErrorsPropagateWithoutQuarantine(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission bits do not apply to root")
	}
	for _, part := range []string{"json", "jsonl"} {
		t.Run(part, func(t *testing.T) {
			store := realLayoutSession(t, t.TempDir())
			if _, _, err := store.CreateRun(testRun("ok", "run")); err != nil {
				t.Fatal(err)
			}
			path := store.sessionPath("s", part)
			if err := os.Chmod(path, 0); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(path, 0o600) })
			runs, err := NewRunStore(store.root).RestoreableWithError()
			if !errors.Is(err, os.ErrPermission) {
				t.Fatalf("permission error did not propagate: %v", err)
			}
			if len(runs) != 1 || runs[0].SessionID != "ok" {
				t.Fatalf("other sessions must still be restored: %#v", runs)
			}
			if _, statErr := os.Stat(path); statErr != nil || len(quarantined(t, store.root)) != 0 {
				t.Fatalf("unreadable file was moved: %v %v", statErr, quarantined(t, store.root))
			}
			if got := NewRunStore(store.root).Restoreable(); len(got) != 1 {
				t.Fatalf("Restoreable changed behaviour: %#v", got)
			}
		})
	}
}

func TestRecoveryUnsupportedSnapshotVersionIsNotQuarantined(t *testing.T) {
	store := NewRunStore(t.TempDir())
	if _, _, err := store.CreateRun(testRun("s", "run")); err != nil {
		t.Fatal(err)
	}
	path := store.sessionPath("s", "json")
	future := []byte(`{"version":2,"session_id":"s","last_sequence":1,"runs":[],"events":[]}`)
	if err := os.WriteFile(path, future, 0o600); err != nil {
		t.Fatal(err)
	}
	runs, err := NewRunStore(store.root).RestoreableWithError()
	if err == nil || len(runs) != 0 {
		t.Fatalf("runs=%#v err=%v", runs, err)
	}
	if kept, _ := os.ReadFile(path); string(kept) != string(future) || len(quarantined(t, store.root)) != 0 {
		t.Fatal("a newer-format snapshot must be left untouched")
	}
}
