package websocket

import (
	"errors"
	"os"
	"sync"
	"testing"
)

func TestRetryFailedSessionLoad(t *testing.T) {
	for _, ext := range []string{"json", "jsonl"} {
		t.Run(ext, func(t *testing.T) {
			root := t.TempDir()
			writer := NewRunStore(root)
			for _, id := range []string{"a", "b"} {
				if _, _, err := writer.CreateRun(testRun(id, "same")); err != nil {
					t.Fatal(err)
				}
				appendTestEvent(t, writer, id, "same", "event-"+id)
			}
			path := writer.sessionPath("a", ext)
			if err := os.Rename(path, path+".saved"); err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
			if err := os.Mkdir(path, 0700); err != nil {
				t.Fatal(err)
			}
			reader := NewRunStore(root)
			if _, _, err := reader.GetRun("a", "same"); err == nil {
				t.Fatal("read unexpectedly succeeded")
			}
			for range 2 {
				runs, err := reader.RestoreableWithError()
				if err == nil || len(runs) != 1 || runs[0].SessionID != "b" {
					t.Errorf("while blocked: runs=%v err=%v", runs, err)
				}
			}
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(path+".saved", path); err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
			var wg sync.WaitGroup
			for range 4 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					runs, err := reader.RestoreableWithError()
					if err != nil || len(runs) != 2 || runs[0].SessionID == runs[1].SessionID {
						t.Errorf("after repair: runs=%v err=%v", runs, err)
					}
					events, err := reader.ReplayWithError("a", "")
					if err != nil || len(events) != 1 || events[0].ID != "event-a" {
						t.Errorf("replay=%v err=%v", events, err)
					}
				}()
			}
			wg.Wait()
		})
	}
}

func TestRecoveryKeepsUncertainCommitBlocked(t *testing.T) {
	store := NewRunStore(t.TempDir())
	if _, _, err := store.CreateRun(testRun("s", "r")); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("journal rollback failed")
	store.session("s").loadErr = failure
	if runs, err := store.RestoreableWithError(); len(runs) != 0 || !errors.Is(err, failure) {
		t.Fatalf("runs=%v err=%v", runs, err)
	}
	if _, _, err := store.GetRun("s", "r"); !errors.Is(err, failure) {
		t.Fatalf("uncertain commit retried: %v", err)
	}
}
