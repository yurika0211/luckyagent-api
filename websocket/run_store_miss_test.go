package websocket

import (
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
)

func TestRunStoreReadMissDoesNotRetainSessions(t *testing.T) {
	s := NewRunStore("")
	for i := 0; i < 100000; i++ {
		id := fmt.Sprintf("missing-%d", i)
		if _, ok, err := s.GetRun(id, "none"); err != nil || ok {
			t.Fatal(ok, err)
		}
	}
	if got := len(s.sessions); got != 0 {
		t.Fatalf("100000 misses retained %d session entries", got)
	}
}

func TestRunStoreMissThenRestoreAndReplay(t *testing.T) {
	root := t.TempDir()
	s := NewRunStore(root)
	for i := 0; i < 99; i++ {
		id := fmt.Sprint(i)
		if _, ok, err := s.GetRun(id, "x"); ok || err != nil {
			t.Fatal(ok, err)
		}
		if err := s.UpdateRun(id, "x", func(*RunRecord) { t.Fatal("updated missing run") }); err != nil {
			t.Fatal(err)
		}
		if len(s.ActiveRuns(id)) != 0 {
			t.Fatal("missing session active")
		}
		if result, err := s.ReplayReconnect(id, 0, ""); err != nil || result.SessionID != id || result.Events == nil || len(result.Events) != 0 {
			t.Fatal(result, err)
		}
	}
	if n := len(s.sessions); n != 0 {
		t.Fatalf("empty disk entries %d", n)
	}
	// A miss cannot hide a subsequently restored journal or snapshot.
	writer := NewRunStore(root)
	for _, id := range []string{"1", "2"} {
		if _, ok, err := writer.CreateRun(RunRecord{SessionID: id, ID: "x", State: "running"}); !ok || err != nil {
			t.Fatal(ok, err)
		}
		if id == "2" {
			e := writer.session(id)
			e.mu.Lock()
			err := writer.checkpointLocked(e)
			e.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(writer.sessionPath(id, "jsonl")); err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
		}
		if r, ok, err := s.GetRun(id, "x"); err != nil || !ok || r.State != "running" {
			t.Fatal(r, ok, err)
		}
	}
	if err := os.WriteFile(s.sessionPath("bad", "json"), []byte("malformed"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.GetRun("bad", "x"); err == nil {
		t.Fatal("load error treated as empty")
	}
}

func TestRunStoreConcurrentMissAndCreate(t *testing.T) {
	s := NewRunStore(t.TempDir())
	var created atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if i%2 == 0 {
				if _, ok, err := s.CreateRun(RunRecord{SessionID: "s", ID: "x"}); err != nil {
					t.Error(err)
				} else if ok {
					created.Add(1)
				}
			} else if _, _, err := s.GetRun("s", "x"); err != nil {
				t.Error(err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if created.Load() != 1 || len(s.sessions) != 1 {
		t.Fatal("split writer ownership", created.Load(), len(s.sessions))
	}
	if _, ok, err := NewRunStore(s.root).GetRun("s", "x"); !ok || err != nil {
		t.Fatal(ok, err)
	}
}

func TestRunStoreMissPreservesActiveSequence(t *testing.T) {
	s := NewRunStore("")
	if _, created, err := s.CreateRun(RunRecord{SessionID: "live", ID: "r", State: "running"}); err != nil || !created {
		t.Fatal(created, err)
	}
	first := &Message{ID: "one"}
	if err := s.AppendEvent("live", "r", first); err != nil {
		t.Fatal(err)
	}
	for i := range 1000 {
		if _, ok, err := s.GetRun(fmt.Sprint(i), "x"); ok || err != nil {
			t.Fatal(ok, err)
		}
	}
	second := &Message{ID: "two"}
	if err := s.AppendEvent("live", "r", second); err != nil {
		t.Fatal(err)
	}
	got, err := s.ReplayReconnect("live", first.Sequence, "")
	if err != nil || first.Sequence == 0 || second.Sequence != first.Sequence+1 || len(got.Events) != 1 || got.Events[0].ID != "two" || len(s.ActiveRuns("live")) != 1 || len(s.sessions) != 1 {
		t.Fatalf("first=%d second=%d replay=%+v err=%v", first.Sequence, second.Sequence, got, err)
	}
}
