package websocket

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestRecoveryProtocolSequenceGapReproducesBrickAndLoss(t *testing.T) {
	dir := t.TempDir()
	store := NewRunStore(dir)

	run1 := testRun("s-gap", "run-1")
	if _, created, err := store.CreateRun(run1); err != nil || !created {
		t.Fatalf("create run-1: created=%v err=%v", created, err)
	}
	appendTestEvent(t, store, "s-gap", "run-1", "e1")
	appendTestEvent(t, store, "s-gap", "run-1", "e2")

	// Inject a sequence gap jumping from sequence 3 to sequence 9 for run-future.
	path := store.sessionPath("s-gap", "jsonl")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	futureRun := testRun("s-gap", "run-future")
	futureLine, _ := json.Marshal(journalRecord{
		Version:   1,
		SessionID: "s-gap",
		Sequence:  9,
		Run:       &futureRun,
	})
	damaged := append(append([]byte(nil), raw...), append(futureLine, '\n')...)
	if err := os.WriteFile(path, damaged, 0o600); err != nil {
		t.Fatal(err)
	}

	restarted := NewRunStore(dir)

	// 1. Pre-gap continuous events MUST remain replayable while reporting *SequenceGapError.
	events, err := restarted.ReplayForReconnectWithError("s-gap", "e1")
	gapErr, ok := IsSequenceGap(err)
	if !ok || !errors.Is(err, ErrSequenceGap) {
		t.Fatalf("expected *SequenceGapError on reconnect replay, got %v", err)
	}
	if gapErr.ExpectedSeq != 4 || gapErr.ActualSeq != 9 || gapErr.ContinuousEndSeq != 3 || gapErr.HighWaterSeq != 9 || gapErr.Reason != "sequence_gap" {
		t.Fatalf("unexpected SequenceGapError metadata: %#v", gapErr)
	}
	if len(events) != 1 || events[0].ID != "e2" {
		t.Fatalf("expected pre-gap contiguous event [e2], got %#v (err=%v)", events, err)
	}

	// 2. Restoreable must NOT re-execute historical interrupted runs.
	if active := restarted.Restoreable(); len(active) != 0 {
		t.Fatalf("expected interrupted session runs not auto-executed, got %#v", active)
	}

	// 3. Retrying run-1 must stay idempotent (created=false, no duplicate execution).
	existing, created, err := restarted.CreateRun(run1)
	if err != nil || created || existing.ID != "run-1" {
		t.Fatalf("retry run-1 = (%#v, %v, %v), want created=false err=nil", existing, created, err)
	}

	// 4. Historical journal gap must NOT permanently block subsequent CreateRun,
	//    and allocated sequences must stay strictly above HighWaterSeq (9).
	run2 := testRun("s-gap", "run-2")
	stored2, created2, err := restarted.CreateRun(run2)
	if err != nil || !created2 || stored2.ID != "run-2" {
		t.Fatalf("subsequent CreateRun(run-2) = (%#v, %v, %v), want created=true err=nil", stored2, created2, err)
	}
	postMsg := &Message{ID: "e-post", EventID: "e-post", Type: TypeStreamChunk, Timestamp: time.Now().UTC(), Data: json.RawMessage(`{"content":"after"}`)}
	if err := restarted.AppendEvent("s-gap", "run-2", postMsg); err != nil {
		t.Fatalf("AppendEvent after gap isolation failed: %v", err)
	}
	if postMsg.Sequence <= 9 {
		t.Fatalf("post-gap event reused sequence <= high_water(9): got %d", postMsg.Sequence)
	}

	// 5. Replaying from before the gap must STILL fail with gap error and must NOT merge post-gap events.
	beforeRes, err := restarted.ReplayReconnect("s-gap", 2, "")
	if _, ok := IsSequenceGap(err); !ok {
		t.Fatalf("ReplayReconnect(seq=2) err=%v, want SequenceGapError", err)
	}
	if len(beforeRes.Events) != 1 || beforeRes.Events[0].ID != "e2" {
		t.Fatalf("ReplayReconnect(seq=2) leaked or lost events: %#v", beforeRes.Events)
	}

	// 6. Replaying from SnapshotSeq (HighWaterSeq=9) across post-gap healthy tail must succeed cleanly.
	postRes, err := restarted.ReplayReconnect("s-gap", 9, "")
	if err != nil {
		t.Fatalf("ReplayReconnect(seq=9) unexpected err=%v", err)
	}
	if len(postRes.Events) != 1 || postRes.Events[0].ID != "e-post" || postRes.Events[0].Sequence != postMsg.Sequence {
		t.Fatalf("ReplayReconnect(seq=9) events = %#v", postRes.Events)
	}

	// 7. Another restart preserves HighWaterSeq and Gap metadata losslessly.
	restartedTwice := NewRunStore(dir)
	postRes2, err := restartedTwice.ReplayReconnect("s-gap", 0, "")
	gapErr2, ok := IsSequenceGap(err)
	if !ok || postRes2.HighWaterSeq < 11 || gapErr2.HighWaterSeq != 9 || gapErr2.ActualSeq != 9 {
		t.Fatalf("after restart ReplayReconnect(0) res=%#v err=%#v", postRes2, gapErr2)
	}
	if len(postRes2.Events) != 2 || postRes2.Events[0].ID != "e1" || postRes2.Events[1].ID != "e2" {
		t.Fatalf("after restart pre-gap events = %#v", postRes2.Events)
	}
}

func TestRecoveryProtocolCorruptMiddlePreservesIdempotencyAndHighWater(t *testing.T) {
	dir := t.TempDir()
	store := NewRunStore(dir)

	run1 := testRun("s-corrupt", "run-1")
	if _, _, err := store.CreateRun(run1); err != nil {
		t.Fatal(err)
	}
	appendTestEvent(t, store, "s-corrupt", "run-1", "before-corrupt")

	path := store.sessionPath("s-corrupt", "jsonl")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	runTail := testRun("s-corrupt", "run-tail")
	runTailLine, _ := json.Marshal(journalRecord{Version: 1, SessionID: "s-corrupt", Sequence: 4, Run: &runTail})
	run1Done := run1
	run1Done.State = "completed"
	run1DoneLine, _ := json.Marshal(journalRecord{Version: 1, SessionID: "s-corrupt", Sequence: 5, Run: &run1Done})

	var buf bytes.Buffer
	buf.Write(raw)
	buf.WriteString("{corrupt-json}\n")
	buf.Write(runTailLine)
	buf.WriteByte('\n')
	buf.Write(run1DoneLine)
	buf.WriteByte('\n')
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	restarted := NewRunStore(dir)

	preEvents, err := restarted.ReplayWithError("s-corrupt", "")
	gapErr, ok := IsSequenceGap(err)
	if !ok || gapErr.HighWaterSeq != 5 {
		t.Fatalf("expected SequenceGapError with HighWaterSeq=5, got %#v (err=%v)", gapErr, err)
	}
	if len(preEvents) != 1 || preEvents[0].ID != "before-corrupt" {
		t.Fatalf("expected [before-corrupt], got %#v", preEvents)
	}

	got1, created1, err := restarted.CreateRun(run1)
	if err != nil || created1 || got1.State != "completed" {
		t.Fatalf("retry run-1 = (%#v, %v, %v), want completed & created=false", got1, created1, err)
	}
	gotTail, createdTailOK, err := restarted.CreateRun(runTail)
	if err != nil || createdTailOK || gotTail.State != "interrupted" {
		t.Fatalf("retry run-tail = (%#v, %v, %v), want interrupted & created=false", gotTail, createdTailOK, err)
	}
	conflictTail := runTail
	conflictTail.Message = "tampered"
	if _, createdTail, err := restarted.CreateRun(conflictTail); !errors.Is(err, ErrRunConflict) || createdTail {
		t.Fatalf("conflict retry run-tail = (created=%v, err=%v), want ErrRunConflict", createdTail, err)
	}

	runNew := testRun("s-corrupt", "run-new")
	if _, createdNew, err := restarted.CreateRun(runNew); err != nil || !createdNew {
		t.Fatalf("CreateRun(run-new) failed: created=%v err=%v", createdNew, err)
	}
	postMsg := &Message{ID: "after-corrupt", EventID: "after-corrupt", Type: TypeStreamEnd, Timestamp: time.Now().UTC()}
	if err := restarted.AppendEvent("s-corrupt", "run-new", postMsg); err != nil {
		t.Fatal(err)
	}
	if postMsg.Sequence != 7 {
		t.Fatalf("expected sequence=7 after high_water=5 + CreateRun(6), got %d", postMsg.Sequence)
	}
}

func TestRecoveryProtocolCrashDuringIsolationRotation(t *testing.T) {
	dir := t.TempDir()
	store := NewRunStore(dir)

	run1 := testRun("s-crash", "run-1")
	if _, _, err := store.CreateRun(run1); err != nil {
		t.Fatal(err)
	}
	appendTestEvent(t, store, "s-crash", "run-1", "e1")

	journalPath := store.sessionPath("s-crash", "jsonl")
	raw, err := os.ReadFile(journalPath)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := append(append([]byte(nil), raw...), []byte("{broken}\n{\"version\":1,\"session_id\":\"s-crash\",\"sequence\":8,\"run\":{\"id\":\"r-tail\",\"session_id\":\"s-crash\",\"state\":\"queued\"}}\n")...)
	if err := os.WriteFile(journalPath, corrupt, 0o600); err != nil {
		t.Fatal(err)
	}

	// First recovery isolates bad tail and writes snapshot + backup + rotates journal.
	restarted := NewRunStore(dir)
	res, err := restarted.ReplayReconnect("s-crash", 0, "")
	gapErr, ok := IsSequenceGap(err)
	if !ok || gapErr.IsolatedFile == "" {
		t.Fatalf("initial isolation failed: res=%#v err=%v", res, err)
	}

	// Simulate a crash between publishing isolated snapshot and rotating the old journal.
	if err := os.WriteFile(journalPath, corrupt, 0o600); err != nil {
		t.Fatal(err)
	}

	// Second restart finishes rotation cleanly without double-isolating or failing CreateRun.
	afterCrash := NewRunStore(dir)
	res2, err2 := afterCrash.ReplayReconnect("s-crash", 0, "")
	gapErr2, ok2 := IsSequenceGap(err2)
	if !ok2 || len(res2.Gaps) != 1 || gapErr2.HighWaterSeq != 8 {
		t.Fatalf("post-crash recovery duplicated or lost gap: gaps=%#v err=%v", res2.Gaps, err2)
	}
	if rotated, err := os.ReadFile(journalPath); err != nil || len(rotated) != 0 {
		t.Fatalf("expected interrupted journal rotation to finish cleanly, len=%d err=%v", len(rotated), err)
	}
	if _, created, err := afterCrash.CreateRun(testRun("s-crash", "run-after-crash")); err != nil || !created {
		t.Fatalf("CreateRun after interrupted rotation = (created=%v, err=%v)", created, err)
	}
	msg := &Message{ID: "post-crash-ev", EventID: "post-crash-ev", Type: TypeStreamChunk, Timestamp: time.Now().UTC()}
	if err := afterCrash.AppendEvent("s-crash", "run-after-crash", msg); err != nil {
		t.Fatal(err)
	}
	if msg.Sequence != 10 {
		t.Fatalf("expected monotonic sequence 10 (after high_water=8 + run=9), got %d", msg.Sequence)
	}
}

func TestRecoveryProtocolNormalAndWireCompatibility(t *testing.T) {
	// 1. Legacy snapshot without high_water_seq / gaps upgrades cleanly.
	dir := t.TempDir()
	store := NewRunStore(dir)
	legacySnap := `{"version":1,"session_id":"s-wire","last_sequence":5,"runs":[{"id":"done","session_id":"s-wire","message":"hi","stream":true,"state":"completed"}],"events":[{"type":"stream_end","session_id":"s-wire","id":"ev-legacy","event_id":"ev-legacy","run_id":"done","timestamp":"2026-01-01T00:00:00Z","data":{"content":"ok"}}]}`
	if err := os.WriteFile(store.sessionPath("s-wire", "json"), []byte(legacySnap), 0o600); err != nil {
		t.Fatal(err)
	}
	run2 := testRun("s-wire", "run-2")
	if _, created, err := store.CreateRun(run2); err != nil || !created {
		t.Fatalf("create run-2 after legacy snapshot: %v", err)
	}
	ev := &Message{ID: "ev-new", EventID: "ev-new", Type: TypeStreamChunk, Timestamp: time.Now().UTC(), Data: json.RawMessage(`{"content":"new"}`)}
	if err := store.AppendEvent("s-wire", "run-2", ev); err != nil {
		t.Fatal(err)
	}
	if ev.Sequence != 7 {
		t.Fatalf("expected sequence 7 after legacy seq=5 + run=6, got %d", ev.Sequence)
	}
	if res, err := store.ReplayReconnect("s-wire", 5, ""); err != nil || len(res.Events) != 1 || res.Events[0].ID != "ev-new" {
		t.Fatalf("ReplayReconnect(5) = (%#v, %v)", res, err)
	}

	// 2. Old vs New CancelData JSON compatibility & exact addressing.
	var oldCancel CancelData
	if err := json.Unmarshal([]byte(`{"session_id":"s1"}`), &oldCancel); err != nil {
		t.Fatal(err)
	}
	if oldCancel.HasExactRunTarget() || oldCancel.SessionID != "s1" {
		t.Fatalf("old CancelData = %#v", oldCancel)
	}
	var newCancel CancelData
	if err := json.Unmarshal([]byte(`{"session_id":"s1","run_id":" run-42 "}`), &newCancel); err != nil {
		t.Fatal(err)
	}
	if !newCancel.HasExactRunTarget() || newCancel.NormalizedRunID() != "run-42" {
		t.Fatalf("new CancelData = %#v", newCancel)
	}

	// 3. Old vs New ReconnectData and Message.Sequence compatibility.
	var oldReconnect ReconnectData
	if err := json.Unmarshal([]byte(`{"last_message_id":"m-1"}`), &oldReconnect); err != nil {
		t.Fatal(err)
	}
	if oldReconnect.LastMessageID != "m-1" || oldReconnect.LastSequence != 0 {
		t.Fatalf("old ReconnectData = %#v", oldReconnect)
	}
	var newReconnect ReconnectData
	if err := json.Unmarshal([]byte(`{"last_message_id":"m-1","last_sequence":42}`), &newReconnect); err != nil {
		t.Fatal(err)
	}
	if newReconnect.LastSequence != 42 {
		t.Fatalf("new ReconnectData = %#v", newReconnect)
	}
	rawMsg, err := json.Marshal(&Message{Type: TypeStreamChunk, SessionID: "s", ID: "m"})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(rawMsg, []byte(`"sequence"`)) {
		t.Fatalf("zero sequence should omit field for wire compatibility: %s", rawMsg)
	}
	var parsedMsg Message
	if err := json.Unmarshal([]byte(`{"type":"stream_chunk","id":"m","sequence":12}`), &parsedMsg); err != nil || parsedMsg.Sequence != 12 {
		t.Fatalf("parsed Message = %#v err=%v", parsedMsg, err)
	}

	// 4. StatusData & ErrorData optional recovery fields preserve old JSON compatibility.
	var oldStatus StatusData
	if err := json.Unmarshal([]byte(`{"state":"idle"}`), &oldStatus); err != nil || oldStatus.State != "idle" || oldStatus.GapFromSeq != 0 {
		t.Fatalf("old StatusData = %#v err=%v", oldStatus, err)
	}
}

func TestRecoveryProtocolConcurrentAppendAndReplayPostGap(t *testing.T) {
	dir := t.TempDir()
	store := NewRunStore(dir)
	if _, _, err := store.CreateRun(testRun("s-race", "init")); err != nil {
		t.Fatal(err)
	}
	path := store.sessionPath("s-race", "jsonl")
	_ = os.WriteFile(path, []byte("{\"version\":1,\"session_id\":\"s-race\",\"sequence\":2,\"run\":{\"id\":\"r-pre\",\"session_id\":\"s-race\",\"state\":\"running\"}}\n{bad}\n{\"version\":1,\"session_id\":\"s-race\",\"sequence\":10,\"run\":{\"id\":\"r-post\",\"session_id\":\"s-race\",\"state\":\"completed\"}}\n"), 0o600)

	restarted := NewRunStore(dir)
	const workers = 6
	const perWorker = 10
	var wg sync.WaitGroup
	seqs := make(chan uint64, workers*perWorker)
	errs := make(chan error, workers*(perWorker+2))

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			runID := fmt.Sprintf("run-%d", id)
			if _, _, err := restarted.CreateRun(testRun("s-race", runID)); err != nil {
				errs <- err
				return
			}
			for i := 0; i < perWorker; i++ {
				msg := &Message{
					ID:        fmt.Sprintf("m-%d-%d", id, i),
					EventID:   fmt.Sprintf("m-%d-%d", id, i),
					Type:      TypeStreamChunk,
					Timestamp: time.Now().UTC(),
					Data:      json.RawMessage(`{"content":"x"}`),
				}
				if err := restarted.AppendEvent("s-race", runID, msg); err != nil {
					errs <- err
					return
				}
				seqs <- msg.Sequence
				if _, replayErr := restarted.ReplayReconnect("s-race", 10, ""); replayErr != nil {
					errs <- replayErr
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(seqs)
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent error: %v", err)
	}
	seen := make(map[uint64]bool, workers*perWorker)
	for seq := range seqs {
		if seq <= 10 {
			t.Fatalf("concurrent write reused sequence <= 10: %d", seq)
		}
		if seen[seq] {
			t.Fatalf("duplicate sequence allocated under concurrency: %d", seq)
		}
		seen[seq] = true
	}
	if len(seen) != workers*perWorker {
		t.Fatalf("expected %d unique event sequences, got %d", workers*perWorker, len(seen))
	}
	_ = filepath.Base(path)
}
