package websocket

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"time"
)

const minJournalCheckpointBytes int64 = 1 << 20

// Each complete newline-terminated record is one durable mutation. A snapshot
// records its last sequence so replay is safe across interrupted checkpoints.
type journalRecord struct {
	Version   int        `json:"version"`
	SessionID string     `json:"session_id"`
	Sequence  uint64     `json:"sequence"`
	Run       *RunRecord `json:"run,omitempty"`
	Event     *Message   `json:"event,omitempty"`
}

func (s *RunStore) sessionPath(sessionID, extension string) string {
	return filepath.Join(s.root, fmt.Sprintf("%x.%s", stableSessionHash(sessionID), extension))
}

func (s *RunStore) loadLocked(entry *runSession) error {
	if entry.loaded {
		return entry.loadErr
	}
	// Initial reads can fail transiently. Publish only a fully replayed
	// session. In contrast, a failed append rollback on a loaded session
	// must remain blocked: its durable commit outcome is unknown.
	next := &runSession{data: persistedSession{Version: 1, SessionID: entry.data.SessionID}}
	entry.loadErr = s.readSession(next)
	if entry.loadErr != nil {
		return entry.loadErr
	}
	entry.data, entry.runs = next.data, next.runs
	entry.journalBytes, entry.snapshotBytes = next.journalBytes, next.snapshotBytes
	entry.lastPrune = next.lastPrune
	entry.loaded = true
	return nil
}

func (s *RunStore) readSession(entry *runSession) error {
	if s.root != "" {
		path := s.sessionPath(entry.data.SessionID, "json")
		raw, err := os.ReadFile(path)
		if err == nil {
			var snapshot persistedSession
			if err := json.Unmarshal(raw, &snapshot); err != nil {
				return fmt.Errorf("load websocket snapshot %s: %w", path, err)
			}
			if snapshot.SessionID != "" && snapshot.SessionID != entry.data.SessionID {
				return fmt.Errorf("websocket snapshot session mismatch: %s", path)
			}
			if snapshot.Version > 1 {
				return fmt.Errorf("unsupported websocket snapshot version %d", snapshot.Version)
			}
			snapshot.Version, snapshot.SessionID = 1, entry.data.SessionID
			entry.data, entry.snapshotBytes = snapshot, int64(len(raw))
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	entry.indexRuns()
	if entry.data.HighWaterSeq < entry.data.Sequence {
		entry.data.HighWaterSeq = entry.data.Sequence
	}
	if s.root != "" {
		if err := s.loadJournalLocked(entry); err != nil {
			return err
		}
	}
	s.pruneLocked(entry)
	return nil
}

func (s *RunStore) loadJournalLocked(entry *runSession) error {
	path := s.sessionPath(entry.data.SessionID, "jsonl")
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	// Windows cannot replace the journal while this reader is open. Keep
	// the session lock across close, quarantine and rotation.
	closeReader := func() error {
		if file == nil {
			return nil
		}
		err := file.Close()
		file = nil
		return err
	}
	defer closeReader()
	if len(entry.data.Gaps) > 0 {
		lastGap := entry.data.Gaps[len(entry.data.Gaps)-1]
		if lastGap.IsolatedFile != "" {
			if bakRaw, bakErr := os.ReadFile(filepath.Join(s.root, lastGap.IsolatedFile)); bakErr == nil {
				if curRaw, curErr := os.ReadFile(path); curErr == nil && bytes.Equal(curRaw, bakRaw) {
					if err := closeReader(); err != nil {
						return err
					}
					if err := replaceRunFile(path, nil); err != nil {
						return err
					}
					entry.journalBytes = 0
					return nil
				}
			}
		}
	}
	reader := bufio.NewReader(file)
	var validBytes int64
	isolate := func(record *journalRecord, reason string) error {
		if err := closeReader(); err != nil {
			return err
		}
		return s.isolateCorruptJournalLocked(entry, path, validBytes, record, reason)
	}
	for {
		line, readErr := reader.ReadBytes('\n')
		if errors.Is(readErr, io.EOF) {
			if len(line) > 0 {
				// A crash may leave even syntactically valid JSON without the
				// commit newline. Remove it before a subsequent append.
				if err := truncateJournal(path, validBytes); err != nil {
					return err
				}
			}
			entry.journalBytes = validBytes
			return nil
		}
		if readErr != nil {
			return readErr
		}
		var record journalRecord
		if err := json.Unmarshal(line, &record); err != nil {
			if _, nextErr := reader.Peek(1); errors.Is(nextErr, io.EOF) {
				if err := truncateJournal(path, validBytes); err != nil {
					return err
				}
				entry.journalBytes = validBytes
				return nil
			}
			return isolate(nil, "corrupt_journal")
		}
		if record.Version != 1 || record.SessionID != entry.data.SessionID || record.Sequence == 0 || (record.Run == nil) == (record.Event == nil) {
			return isolate(nil, "corrupt_journal")
		}
		if record.Run != nil && record.Run.SessionID != record.SessionID {
			return isolate(nil, "corrupt_journal")
		}
		if record.Sequence > entry.data.Sequence {
			if record.Sequence != entry.data.Sequence+1 {
				return isolate(&record, "sequence_gap")
			}
			if record.Run != nil {
				entry.setRun(*record.Run)
			} else {
				ev := cloneMessage(record.Event)
				if ev.Sequence == 0 {
					ev.Sequence = record.Sequence
				}
				entry.data.Events = append(entry.data.Events, ev)
			}
			entry.data.Sequence = record.Sequence
			if entry.data.Sequence > entry.data.HighWaterSeq {
				entry.data.HighWaterSeq = entry.data.Sequence
			}
		}
		validBytes += int64(len(line))
	}
}

type salvagedJournalRun struct {
	seq uint64
	run RunRecord
}

// isolateCorruptJournalLocked quarantines an interior corruption or sequence gap
// without discarding historical run idempotency records or resetting sequence
// high-water marks. Contiguous events strictly prior to faultOffset remain
// intact, active runs are marked interrupted so Restoreable never re-runs them,
// the raw journal is preserved in a .bak archive, and Sequence/HighWaterSeq
// advance beyond every observed sequence before rotating the active journal.
func (s *RunStore) isolateCorruptJournalLocked(entry *runSession, path string, faultOffset int64, triggerRecord *journalRecord, reason string) error {
	rawJournal, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	continuousEndSeq := entry.data.Sequence
	expectedSeq := continuousEndSeq + 1
	maxSeq := max(entry.data.Sequence, entry.data.HighWaterSeq)
	var actualSeq uint64
	if triggerRecord != nil {
		actualSeq = triggerRecord.Sequence
		if triggerRecord.Sequence > maxSeq {
			maxSeq = triggerRecord.Sequence
		}
	}

	salvagedByID := make(map[string]salvagedJournalRun)
	if faultOffset >= 0 && int(faultOffset) < len(rawJournal) {
		for _, rawLine := range bytes.SplitAfter(rawJournal[faultOffset:], []byte{'\n'}) {
			if len(rawLine) == 0 || rawLine[len(rawLine)-1] != '\n' {
				continue
			}
			var rec journalRecord
			if err := json.Unmarshal(rawLine, &rec); err != nil {
				continue
			}
			if rec.Version != 1 || rec.SessionID != entry.data.SessionID || rec.Sequence == 0 || (rec.Run == nil) == (rec.Event == nil) {
				continue
			}
			if rec.Run != nil && rec.Run.SessionID != rec.SessionID {
				continue
			}
			if rec.Sequence > maxSeq {
				maxSeq = rec.Sequence
			}
			if rec.Run != nil {
				if prev, ok := salvagedByID[rec.Run.ID]; !ok || rec.Sequence > prev.seq {
					salvagedByID[rec.Run.ID] = salvagedJournalRun{seq: rec.Sequence, run: cloneRun(*rec.Run)}
				}
			}
		}
	}

	salvagedList := make([]salvagedJournalRun, 0, len(salvagedByID))
	for _, item := range salvagedByID {
		salvagedList = append(salvagedList, item)
	}
	sort.Slice(salvagedList, func(i, j int) bool { return salvagedList[i].seq < salvagedList[j].seq })
	for _, item := range salvagedList {
		entry.setRun(item.run)
	}

	now := time.Now().UTC()
	for _, run := range entry.data.Runs {
		if run != nil && isActive(run.State) {
			run.State = "interrupted"
			run.UpdatedAt = now
		}
	}

	bakPath := s.sessionPath(entry.data.SessionID, fmt.Sprintf("gap-%d.jsonl.bak", expectedSeq))
	if err := replaceRunFile(bakPath, rawJournal); err != nil {
		return err
	}

	entry.data.Gaps = append(entry.data.Gaps, SequenceGap{
		FromSeq:      expectedSeq,
		ToSeq:        maxSeq + 1,
		ContinuousTo: continuousEndSeq,
		ActualSeq:    actualSeq,
		HighWaterSeq: maxSeq,
		ByteOffset:   faultOffset,
		IsolatedFile: filepath.Base(bakPath),
		Reason:       reason,
		DetectedAt:   now,
	})
	entry.data.Sequence = maxSeq
	entry.data.HighWaterSeq = maxSeq

	if err := s.checkpointLocked(entry); err != nil {
		return err
	}
	slog.Warn("isolated damaged websocket journal",
		"session", entry.data.SessionID,
		"reason", reason,
		"byte_offset", faultOffset,
		"expected_seq", expectedSeq,
		"actual_seq", actualSeq,
		"high_water_seq", maxSeq,
		"isolated_file", filepath.Base(bakPath))
	return nil
}

func truncateJournal(path string, length int64) error {
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	if err := file.Truncate(length); err != nil {
		return err
	}
	return file.Sync()
}

func (s *RunStore) appendLocked(entry *runSession, record journalRecord) error {
	nextSeq := max(entry.data.Sequence, entry.data.HighWaterSeq) + 1
	record.Version, record.SessionID, record.Sequence = 1, entry.data.SessionID, nextSeq
	if record.Event != nil {
		record.Event.Sequence = nextSeq
	}
	if s.root == "" {
		entry.data.Sequence = nextSeq
		entry.data.HighWaterSeq = nextSeq
		return nil
	}
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if err := os.MkdirAll(s.root, 0o755); err != nil {
		return err
	}
	path := s.sessionPath(entry.data.SessionID, "jsonl")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	rollback := func(cause error) error {
		if err := file.Truncate(info.Size()); err != nil {
			entry.loadErr = errors.Join(cause, fmt.Errorf("rollback websocket journal: %w", err))
			return entry.loadErr
		}
		if err := file.Sync(); err != nil {
			entry.loadErr = errors.Join(cause, fmt.Errorf("sync websocket journal rollback: %w", err))
			return entry.loadErr
		}
		return cause
	}
	if count, err := file.Write(raw); err != nil {
		return rollback(err)
	} else if count != len(raw) {
		return rollback(io.ErrShortWrite)
	}
	if err := file.Sync(); err != nil {
		return rollback(err)
	}
	if info.Size() == 0 {
		if err := syncDirectory(s.root); err != nil {
			return rollback(err)
		}
	}
	entry.data.Sequence = record.Sequence
	if record.Sequence > entry.data.HighWaterSeq {
		entry.data.HighWaterSeq = record.Sequence
	}
	entry.journalBytes = info.Size() + int64(len(raw))
	return nil
}

func (s *RunStore) maintainLocked(entry *runSession) {
	if s.root == "" {
		return
	}
	// Growing snapshots use a geometric checkpoint interval, so appending N
	// events does not repeatedly encode/write the preceding N events. Hourly
	// checkpoints also discard records removed by the retention policy.
	threshold := max(minJournalCheckpointBytes, entry.snapshotBytes)
	if entry.journalBytes < threshold && time.Since(entry.data.CheckpointAt) < time.Hour {
		return
	}
	if err := s.checkpointLocked(entry); err != nil {
		// The mutation was already committed to the journal. A failed optional
		// checkpoint must not turn an accepted run into an apparent failure.
		slog.Warn("websocket journal checkpoint failed", "session", entry.data.SessionID, "error", err)
	}
}

func (s *RunStore) checkpointLocked(entry *runSession) error {
	s.pruneLocked(entry)
	snapshot := entry.data
	snapshot.CheckpointAt = time.Now().UTC()
	raw, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if err := replaceRunFile(s.sessionPath(snapshot.SessionID, "json"), raw); err != nil {
		return err
	}
	entry.data.CheckpointAt, entry.snapshotBytes = snapshot.CheckpointAt, int64(len(raw))
	// Publishing the snapshot first is essential. If rotation is interrupted,
	// the loader skips journal sequences already represented by the snapshot.
	err = replaceRunFile(s.sessionPath(snapshot.SessionID, "jsonl"), nil)
	if info, statErr := os.Stat(s.sessionPath(snapshot.SessionID, "jsonl")); statErr == nil {
		entry.journalBytes = info.Size()
	}
	return err
}

func replaceRunFile(path string, raw []byte) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".runs-*.tmp")
	if err != nil {
		return err
	}
	name := file.Name()
	defer os.Remove(name)
	if _, err := io.Copy(file, bytes.NewReader(raw)); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(path))
}
