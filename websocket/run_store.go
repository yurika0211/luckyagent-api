package websocket

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/yurika0211/luckyagent-gateway"
)

const runStoreRetention = 7 * 24 * time.Hour

var (
	ErrRunConflict = errors.New("websocket run id already used with different input")
	ErrSequenceGap = errors.New("websocket journal sequence gap")
)

// SequenceGap records a non-contiguous journal interval detected and isolated
// during recovery. Sequence allocation continues strictly above HighWaterSeq.
type SequenceGap struct {
	FromSeq      uint64    `json:"from_seq"`
	ToSeq        uint64    `json:"to_seq,omitempty"`
	ContinuousTo uint64    `json:"continuous_to,omitempty"`
	ActualSeq    uint64    `json:"actual_seq,omitempty"`
	HighWaterSeq uint64    `json:"high_water_seq"`
	ByteOffset   int64     `json:"byte_offset,omitempty"`
	IsolatedFile string    `json:"isolated_file,omitempty"`
	Reason       string    `json:"reason,omitempty"`
	DetectedAt   time.Time `json:"detected_at,omitempty"`
}

// SequenceGapError describes a durable-stream discontinuity encountered while
// replaying across a journal gap or isolated corrupted segment.
type SequenceGapError struct {
	SessionID        string
	ExpectedSeq      uint64
	ActualSeq        uint64
	ContinuousEndSeq uint64
	HighWaterSeq     uint64
	ByteOffset       int64
	IsolatedFile     string
	Reason           string
}

func (e *SequenceGapError) Error() string {
	if e == nil {
		return ErrSequenceGap.Error()
	}
	reason := e.Reason
	if reason == "" {
		reason = "sequence_gap"
	}
	if e.ActualSeq > 0 {
		return fmt.Sprintf("websocket journal %s at byte %d: session %q expected seq %d got %d (high_water=%d)",
			reason, e.ByteOffset, e.SessionID, e.ExpectedSeq, e.ActualSeq, e.HighWaterSeq)
	}
	return fmt.Sprintf("websocket journal %s at byte %d: session %q expected seq %d (high_water=%d)",
		reason, e.ByteOffset, e.SessionID, e.ExpectedSeq, e.HighWaterSeq)
}

func (e *SequenceGapError) Unwrap() error { return ErrSequenceGap }

// IsSequenceGap extracts *SequenceGapError from an error chain when present.
func IsSequenceGap(err error) (*SequenceGapError, bool) {
	var gapErr *SequenceGapError
	if errors.As(err, &gapErr) {
		return gapErr, true
	}
	return nil, false
}

func (g SequenceGap) toError(sessionID string) *SequenceGapError {
	return &SequenceGapError{
		SessionID:        sessionID,
		ExpectedSeq:      g.FromSeq,
		ActualSeq:        g.ActualSeq,
		ContinuousEndSeq: g.ContinuousTo,
		HighWaterSeq:     g.HighWaterSeq,
		ByteOffset:       g.ByteOffset,
		IsolatedFile:     g.IsolatedFile,
		Reason:           g.Reason,
	}
}

// ReplayResult provides gap-aware replay metadata for reconnect consumers.
type ReplayResult struct {
	SessionID        string
	Events           []*Message
	ContinuousEndSeq uint64
	HighWaterSeq     uint64
	HasGap           bool
	Gap              *SequenceGapError
	Gaps             []SequenceGap
	ActiveRuns       []RunRecord
}

type RunRecord struct {
	ID          string               `json:"id"`
	SessionID   string               `json:"session_id"`
	ParentID    string               `json:"parent_id"`
	Message     string               `json:"message"`
	Stream      bool                 `json:"stream"`
	MaxIter     int                  `json:"max_iterations,omitempty"`
	ProfileID   string               `json:"profile_id,omitempty"`
	Attachments []gateway.Attachment `json:"attachments,omitempty"`
	TaskID      string               `json:"task_id,omitempty"`
	State       string               `json:"state"`
	CreatedAt   time.Time            `json:"created_at"`
	UpdatedAt   time.Time            `json:"updated_at"`
}

// Sequence makes snapshot replacement followed by journal rotation crash safe.
// Old JSON snapshots without last_sequence are sequence zero.
// HighWaterSeq tracks the highest sequence ever observed or allocated in the
// session so isolating a corrupted or gapped tail never reuses sequence numbers.
type persistedSession struct {
	Version      int           `json:"version"`
	SessionID    string        `json:"session_id"`
	Sequence     uint64        `json:"last_sequence,omitempty"`
	HighWaterSeq uint64        `json:"high_water_seq,omitempty"`
	Gaps         []SequenceGap `json:"gaps,omitempty"`
	CheckpointAt time.Time     `json:"checkpoint_at,omitempty"`
	Runs         []*RunRecord  `json:"runs,omitempty"`
	Events       []*Message    `json:"events,omitempty"`
}

type runSession struct {
	mu            sync.Mutex
	loaded        bool
	loadErr       error
	data          persistedSession
	runs          map[string]int
	journalBytes  int64
	snapshotBytes int64
	lastPrune     time.Time
}

type RunStore struct {
	root     string
	mu       sync.Mutex // map only; never held during disk I/O
	sessions map[string]*runSession
}

func NewRunStore(root string) *RunStore {
	return &RunStore{root: strings.TrimSpace(root), sessions: make(map[string]*runSession)}
}

func (s *RunStore) session(sessionID string) *runSession {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.sessions[sessionID]
	if entry == nil {
		entry = &runSession{data: persistedSession{Version: 1, SessionID: sessionID}}
		s.sessions[sessionID] = entry
	}
	return entry
}

// existingSession avoids keeping a lock, run index and event history for
// every miss. Only a writer or a possible on-disk session publishes an entry.
// Never evict the shared lock while another caller may still own it.
func (s *RunStore) existingSession(sessionID string) *runSession {
	s.mu.Lock()
	entry := s.sessions[sessionID]
	s.mu.Unlock()
	if entry != nil || s.root == "" {
		return entry
	}
	// Stat outside the map lock. Errors other than absence go through the
	// normal loader so that permission and recovery errors stay visible.
	for _, extension := range []string{"json", "jsonl"} {
		if _, err := os.Stat(s.sessionPath(sessionID, extension)); !errors.Is(err, os.ErrNotExist) {
			return s.session(sessionID)
		}
	}
	// A concurrent writer publishes its lock before touching the filesystem.
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessions[sessionID]
}

func (entry *runSession) indexRuns() {
	entry.runs = make(map[string]int, len(entry.data.Runs))
	for i, run := range entry.data.Runs {
		if run != nil {
			entry.runs[run.ID] = i
		}
	}
}

func (entry *runSession) setRun(run RunRecord) {
	copyRun := cloneRun(run)
	if index, ok := entry.runs[run.ID]; ok {
		entry.data.Runs[index] = &copyRun
	} else {
		entry.runs[run.ID] = len(entry.data.Runs)
		entry.data.Runs = append(entry.data.Runs, &copyRun)
	}
}

func cloneRun(run RunRecord) RunRecord {
	if run.Attachments != nil {
		run.Attachments = append([]gateway.Attachment(nil), run.Attachments...)
		for i := range run.Attachments {
			a := &run.Attachments[i]
			a.Data = append([]byte(nil), a.Data...)
			if a.Metadata != nil {
				metadata := make(map[string]string, len(a.Metadata))
				for key, value := range a.Metadata {
					metadata[key] = value
				}
				a.Metadata = metadata
			}
		}
	}
	return run
}

func sameRunInput(a, b RunRecord) bool {
	if a.Message != b.Message || a.Stream != b.Stream || a.MaxIter != b.MaxIter || a.ProfileID != b.ProfileID {
		return false
	}
	// Normalize optional empty/nil attachment fields and map key order.
	left, _ := json.Marshal(struct {
		Attachments []gateway.Attachment `json:"attachments,omitempty"`
	}{a.Attachments})
	right, _ := json.Marshal(struct {
		Attachments []gateway.Attachment `json:"attachments,omitempty"`
	}{b.Attachments})
	return bytes.Equal(left, right)
}

// CreateRun atomically creates (session_id, id), durably before returning true.
// An identical retry returns the existing record and created=false, retaining
// its execution state. Different Message, Stream, MaxIter, ProfileID or
// Attachments returns ErrRunConflict without overwriting the original record.
// ParentID, task/state fields and timestamps do not form the input identity.
func (s *RunStore) CreateRun(run RunRecord) (stored RunRecord, created bool, err error) {
	if strings.TrimSpace(run.SessionID) == "" || strings.TrimSpace(run.ID) == "" {
		return RunRecord{}, false, errors.New("websocket run requires session_id and id")
	}
	if run.State == "" {
		run.State = "queued"
	}
	if run.CreatedAt.IsZero() {
		run.CreatedAt = time.Now().UTC()
	}
	if run.UpdatedAt.IsZero() {
		run.UpdatedAt = run.CreatedAt
	}
	entry := s.session(run.SessionID)
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if err := s.loadLocked(entry); err != nil {
		return RunRecord{}, false, err
	}
	s.pruneDueLocked(entry)
	if index, ok := entry.runs[run.ID]; ok {
		existing := cloneRun(*entry.data.Runs[index])
		if !sameRunInput(existing, run) {
			return existing, false, fmt.Errorf("%w: session %q run %q", ErrRunConflict, run.SessionID, run.ID)
		}
		return existing, false, nil
	}
	run = cloneRun(run)
	if err := s.appendLocked(entry, journalRecord{Run: &run}); err != nil {
		return RunRecord{}, false, err
	}
	entry.setRun(run)
	s.maintainLocked(entry)
	return cloneRun(run), true, nil
}

// GetRun returns an independent copy of a run and any persistence load error.
func (s *RunStore) GetRun(sessionID, runID string) (RunRecord, bool, error) {
	entry := s.existingSession(sessionID)
	if entry == nil {
		return RunRecord{}, false, nil
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if err := s.loadLocked(entry); err != nil {
		return RunRecord{}, false, err
	}
	s.pruneDueLocked(entry)
	if index, ok := entry.runs[runID]; ok {
		return cloneRun(*entry.data.Runs[index]), true, nil
	}
	return RunRecord{}, false, nil
}

func (s *RunStore) UpdateRun(sessionID, runID string, update func(*RunRecord)) error {
	entry := s.existingSession(sessionID)
	if entry == nil {
		return nil
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if err := s.loadLocked(entry); err != nil {
		return err
	}
	index, ok := entry.runs[runID]
	if !ok {
		return nil
	}
	run := cloneRun(*entry.data.Runs[index])
	update(&run)
	run.ID, run.SessionID = runID, sessionID
	run.UpdatedAt = time.Now().UTC()
	if err := s.appendLocked(entry, journalRecord{Run: &run}); err != nil {
		return err
	}
	wasActive := isActive(entry.data.Runs[index].State)
	entry.setRun(run)
	if wasActive && !isActive(run.State) {
		s.pruneLocked(entry)
	} else {
		s.pruneDueLocked(entry)
	}
	s.maintainLocked(entry)
	return nil
}

func (s *RunStore) AppendEvent(sessionID, runID string, msg *Message) error {
	if msg == nil {
		return nil
	}
	entry := s.session(sessionID)
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if err := s.loadLocked(entry); err != nil {
		return err
	}
	s.pruneDueLocked(entry)
	copyMsg := cloneMessage(msg)
	copyMsg.RunID, copyMsg.SessionID = runID, sessionID
	if copyMsg.Timestamp.Before(time.Now().Add(-runStoreRetention)) {
		index, ok := entry.runs[runID]
		if !ok || !isActive(entry.data.Runs[index].State) {
			return nil
		}
	}
	if err := s.appendLocked(entry, journalRecord{Event: copyMsg}); err != nil {
		return err
	}
	msg.Sequence = copyMsg.Sequence
	entry.data.Events = append(entry.data.Events, copyMsg)
	s.maintainLocked(entry)
	return nil
}

func isActive(state string) bool { return state == "queued" || state == "running" }

func (s *RunStore) pruneDueLocked(entry *runSession) {
	if time.Since(entry.lastPrune) >= time.Hour {
		s.pruneLocked(entry)
	}
}

func (s *RunStore) pruneLocked(entry *runSession) {
	cutoff := time.Now().Add(-runStoreRetention)
	active := make(map[string]bool)
	runs := entry.data.Runs[:0]
	for _, run := range entry.data.Runs {
		if run == nil {
			continue
		}
		if isActive(run.State) {
			active[run.ID] = true
			runs = append(runs, run)
		} else if run.UpdatedAt.After(cutoff) {
			runs = append(runs, run)
		}
	}
	clear(entry.data.Runs[len(runs):])
	entry.data.Runs = runs
	events := entry.data.Events[:0]
	for _, event := range entry.data.Events {
		if event != nil && (!event.Timestamp.Before(cutoff) || active[event.RunID]) {
			events = append(events, event)
		}
	}
	clear(entry.data.Events[len(events):])
	entry.data.Events = events
	entry.indexRuns()
	entry.lastPrune = time.Now()
}

func (s *RunStore) Replay(sessionID, lastMessageID string) []*Message {
	events, _ := s.ReplayWithError(sessionID, lastMessageID)
	return events
}

// ReplayWithError is Replay with explicit durable-stream recovery errors.
func (s *RunStore) ReplayWithError(sessionID, lastMessageID string) ([]*Message, error) {
	result, err := s.replayWithOptions(sessionID, 0, lastMessageID, false)
	return result.Events, err
}

func replayStart(events []*Message, lastMessageID string) (int, bool) {
	if lastMessageID != "" {
		for i, event := range events {
			if event != nil && (event.ID == lastMessageID || event.EventID == lastMessageID) {
				return i + 1, true
			}
		}
	}
	return 0, false
}

func (s *RunStore) ReplayForReconnect(sessionID, lastMessageID string) []*Message {
	events, _ := s.ReplayForReconnectWithError(sessionID, lastMessageID)
	return events
}

// ReplayForReconnectWithError exposes recovery failures to callers that must not
// report a successful reconnect after a corrupt or unreadable durable stream.
func (s *RunStore) ReplayForReconnectWithError(sessionID, lastMessageID string) ([]*Message, error) {
	result, err := s.replayWithOptions(sessionID, 0, lastMessageID, true)
	return result.Events, err
}

// ReplayReconnect replays contiguous events starting after lastSequence (if > 0)
// or lastMessageID, preserving pre-gap contiguous events alongside a structured
// *SequenceGapError when the cursor precedes an isolated gap.
func (s *RunStore) ReplayReconnect(sessionID string, lastSequence uint64, lastMessageID string) (ReplayResult, error) {
	return s.replayWithOptions(sessionID, lastSequence, lastMessageID, true)
}

func (s *RunStore) replayWithOptions(sessionID string, lastSequence uint64, lastMessageID string, reconnectActiveOnly bool) (ReplayResult, error) {
	entry := s.existingSession(sessionID)
	if entry == nil {
		return ReplayResult{SessionID: sessionID, Events: []*Message{}}, nil
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if err := s.loadLocked(entry); err != nil {
		return ReplayResult{SessionID: sessionID}, err
	}
	s.pruneDueLocked(entry)

	start, cursorFound, cursorSeq := resolveReplayCursor(entry.data.Events, lastSequence, lastMessageID)
	gap, hasGap := firstGapAfterCursor(entry.data.Gaps, cursorSeq)

	var candidates []*Message
	if reconnectActiveOnly && lastSequence == 0 && !cursorFound {
		runIDs := activeRunIDs(&entry.data)
		if hasGap {
			for runID := range interruptedRunIDs(&entry.data) {
				runIDs[runID] = true
			}
		}
		candidates = cloneEventsForRuns(entry.data.Events, runIDs)
	} else {
		candidates = cloneEvents(entry.data.Events[start:])
	}

	result := ReplayResult{
		SessionID:        entry.data.SessionID,
		HighWaterSeq:     max(entry.data.Sequence, entry.data.HighWaterSeq),
		ContinuousEndSeq: entry.data.Sequence,
		Gaps:             append([]SequenceGap(nil), entry.data.Gaps...),
		ActiveRuns:       restoreableRunRecords(entry.data.SessionID, entry.data.Runs),
	}
	if hasGap {
		result.Events = eventsBeforeSequence(candidates, gap.FromSeq)
		result.ContinuousEndSeq = gap.ContinuousTo
		gapErr := gap.toError(entry.data.SessionID)
		result.HasGap = true
		result.Gap = gapErr
		return result, gapErr
	}
	result.Events = candidates
	return result, nil
}

func resolveReplayCursor(events []*Message, lastSequence uint64, lastMessageID string) (start int, found bool, cursorSeq uint64) {
	if lastMessageID != "" {
		if idx, ok := replayStart(events, lastMessageID); ok {
			start, found = idx, true
			if idx > 0 && events[idx-1] != nil {
				cursorSeq = events[idx-1].Sequence
			}
		}
	}
	if lastSequence > 0 {
		cursorSeq = lastSequence
		if !found || (start > 0 && events[start-1] != nil && events[start-1].Sequence < lastSequence) {
			start = len(events)
			for i, ev := range events {
				if ev != nil && ev.Sequence > lastSequence {
					start = i
					break
				}
			}
		}
		return start, true, cursorSeq
	}
	return start, found, cursorSeq
}

func firstGapAfterCursor(gaps []SequenceGap, cursorSeq uint64) (SequenceGap, bool) {
	for _, gap := range gaps {
		if cursorSeq < gap.HighWaterSeq {
			return gap, true
		}
	}
	return SequenceGap{}, false
}

func eventsBeforeSequence(events []*Message, limitSeq uint64) []*Message {
	if len(events) == 0 || limitSeq == 0 {
		return nil
	}
	var filtered []*Message
	for _, ev := range events {
		if ev != nil && ev.Sequence < limitSeq {
			filtered = append(filtered, ev)
		}
	}
	return filtered
}

func interruptedRunIDs(session *persistedSession) map[string]bool {
	interrupted := make(map[string]bool)
	for _, run := range session.Runs {
		if run != nil && run.State == "interrupted" {
			interrupted[run.ID] = true
		}
	}
	return interrupted
}

func activeRunIDs(session *persistedSession) map[string]bool {
	active := make(map[string]bool)
	for _, run := range session.Runs {
		if run != nil && isActive(run.State) {
			active[run.ID] = true
		}
	}
	return active
}

func cloneMessage(event *Message) *Message {
	copyMsg := *event
	copyMsg.Data = append(json.RawMessage(nil), event.Data...)
	return &copyMsg
}

func cloneEvents(events []*Message) []*Message {
	result := make([]*Message, 0, len(events))
	for _, event := range events {
		if event != nil {
			result = append(result, cloneMessage(event))
		}
	}
	return result
}

func cloneEventsForRuns(events []*Message, runIDs map[string]bool) []*Message {
	result := make([]*Message, 0, len(events))
	for _, event := range events {
		if event != nil && runIDs[event.RunID] {
			result = append(result, cloneMessage(event))
		}
	}
	return result
}

func (s *RunStore) ActiveRuns(sessionID string) []RunRecord {
	entry := s.existingSession(sessionID)
	if entry == nil {
		return nil
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if s.loadLocked(entry) != nil {
		return nil
	}
	s.pruneDueLocked(entry)
	var result []RunRecord
	for _, run := range entry.data.Runs {
		if run != nil && isActive(run.State) {
			result = append(result, cloneRun(*run))
		}
	}
	return result
}

// Restoreable returns queued and running runs for the host to resume. Failures
// that kept a session from being scanned are logged; RestoreableWithError also
// returns them.
func (s *RunStore) Restoreable() []RunRecord {
	runs, _ := s.RestoreableWithError()
	return runs
}

// RestoreableWithError is Restoreable plus the I/O errors (such as permission
// denied) that left sessions unscanned. Those sessions' files are not modified.
// The runs of every other session are still returned.
func (s *RunStore) RestoreableWithError() ([]RunRecord, error) {
	s.mu.Lock()
	entries := make(map[string]*runSession, len(s.sessions))
	for id, entry := range s.sessions {
		entries[id] = entry
	}
	s.mu.Unlock()
	// Cached state remains authoritative. Disk-only recovery scans metadata
	// without creating runSession entries or retaining completed event histories.
	cached := make(map[string]bool, len(entries))
	var result []RunRecord
	var problems []error
	for id, entry := range entries {
		entry.mu.Lock()
		if entry.loaded || entry.loadErr != nil {
			cached[id] = true
			if err := s.loadLocked(entry); err != nil {
				problems = append(problems, fmt.Errorf("recover websocket session %x: %w", stableSessionHash(id), err))
			} else {
				result = append(result, restoreableRunRecords(id, entry.data.Runs)...)
			}
		}
		entry.mu.Unlock()
	}
	disk, err := s.scanRestoreableDiskRuns(cached)
	result = append(result, disk...)
	sort.SliceStable(result, func(i, j int) bool { return result[i].CreatedAt.Before(result[j].CreatedAt) })
	return result, errors.Join(append(problems, err)...)
}

func restoreableRunRecords(sessionID string, runs []*RunRecord) []RunRecord {
	var active []RunRecord
	for _, run := range runs {
		if run == nil || (run.State != "queued" && run.State != "running") {
			continue
		}
		copyRun := cloneRun(*run)
		if strings.TrimSpace(copyRun.SessionID) == "" {
			copyRun.SessionID = sessionID
		}
		active = append(active, copyRun)
	}
	return active
}

// scanActiveRunsFromFile reads recovery metadata without decoding events. The
// writer places session_id and runs before events; older field orders still
// work, but require streaming past intervening values. Event replay remains a
// separate, lazy read through loadLocked.
func scanActiveRunsFromFile(path string) (string, []RunRecord, error) {
	metadata, err := scanRunSnapshot(path)
	return metadata.sessionID, restoreableRunRecords(metadata.sessionID, metadata.runs), err
}

func skipJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	if delim != '{' && delim != '[' {
		return fmt.Errorf("unexpected JSON delimiter %q", delim)
	}
	for decoder.More() {
		if delim == '{' {
			if _, err := decoder.Token(); err != nil {
				return err
			}
		}
		if err := skipJSONValue(decoder); err != nil {
			return err
		}
	}
	_, err = decoder.Token()
	return err
}

func isWebsocketSessionFile(path string) bool {
	name := filepath.Base(path)
	return !strings.HasPrefix(name, ".") && strings.HasSuffix(name, ".json") && !strings.Contains(name, ".tmp.")
}

func stableSessionHash(sessionID string) uint64 {
	var hash uint64 = 1469598103934665603
	for i := 0; i < len(sessionID); i++ {
		hash ^= uint64(sessionID[i])
		hash *= 1099511628211
	}
	return hash
}
