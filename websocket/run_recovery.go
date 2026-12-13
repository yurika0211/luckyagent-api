package websocket

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type runRecoveryMetadata struct {
	sessionID string
	sequence  uint64
	runs      []*RunRecord
	// prefixMissing marks a journal whose snapshot is absent or unreadable.
	// Such a journal starts after the lost prefix (the first checkpoint holds
	// sequence 1), so its first record defines where contiguity is checked from.
	prefixMissing bool
}

// corruptRecoveryError marks content that cannot be decoded or violates the
// file format. Open, read, permission and unsupported-version errors are not
// corruption: they say nothing about the file's bytes, so nothing may be moved.
type corruptRecoveryError struct{ err error }

func (e corruptRecoveryError) Error() string { return e.err.Error() }
func (e corruptRecoveryError) Unwrap() error { return e.err }

func corruptRecovery(err error) error { return corruptRecoveryError{err} }

// isRecoveryCorruption reports decode and format failures. An empty or
// truncated file surfaces as EOF from the decoder and counts as corruption.
func isRecoveryCorruption(err error) bool {
	var corrupt corruptRecoveryError
	var syntax *json.SyntaxError
	var typed *json.UnmarshalTypeError
	return errors.As(err, &corrupt) || errors.As(err, &syntax) || errors.As(err, &typed) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

// quarantineRecoveryFile moves an undecodable file aside so the session's next
// load starts clean instead of failing forever. The bytes are kept for
// inspection; recovery ignores the renamed file.
func quarantineRecoveryFile(path string) (string, error) {
	now := time.Now().UTC()
	target := fmt.Sprintf("%s.corrupt-%s-%09d", path, now.Format("20060102T150405Z"), now.Nanosecond())
	return target, os.Rename(path, target)
}

// scanRunSnapshot reads metadata up to the event field in the canonical format.
// Older field orders are streamed past; only active run records are retained.
func scanRunSnapshot(path string) (runRecoveryMetadata, error) {
	var metadata runRecoveryMetadata
	file, err := os.Open(path)
	if err != nil {
		return metadata, err
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	if token, err := decoder.Token(); err != nil {
		return metadata, err
	} else if token != json.Delim('{') {
		return metadata, corruptRecovery(errors.New("expected websocket snapshot object"))
	}
	haveRuns, haveSequence, haveVersion := false, false, false
	for decoder.More() {
		key, err := decoder.Token()
		if err != nil {
			return metadata, err
		}
		switch key {
		case "session_id":
			err = decoder.Decode(&metadata.sessionID)
		case "last_sequence":
			err = decoder.Decode(&metadata.sequence)
			haveSequence = err == nil
		case "version":
			haveVersion = true
			var version int
			err = decoder.Decode(&version)
			if err == nil && version > 1 {
				err = fmt.Errorf("unsupported websocket snapshot version %d", version)
			}
		case "runs":
			metadata.runs, err = scanRecoveryRunArray(decoder)
			haveRuns = true
		case "events":
			if metadata.sessionID != "" && haveRuns && haveSequence {
				return metadata, nil
			}
			err = skipJSONValue(decoder)
			// Legacy metadata-only records have no format version/sequence.
			// Keep main's tolerance of their unread event tail. Versioned
			// files must instead find a sequence after a reordered events field.
			if err != nil && !haveVersion && metadata.sessionID != "" && haveRuns {
				return metadata, nil
			}
		default:
			err = skipJSONValue(decoder)
		}
		if err != nil {
			return metadata, err
		}
	}
	_, err = decoder.Token()
	return metadata, err
}

func scanRecoveryRunArray(decoder *json.Decoder) ([]*RunRecord, error) {
	token, err := decoder.Token()
	if err != nil || token == nil {
		return nil, err
	}
	if token != json.Delim('[') {
		return nil, corruptRecovery(errors.New("expected websocket runs array"))
	}
	var active []*RunRecord
	for decoder.More() {
		var run *RunRecord
		if err := decoder.Decode(&run); err != nil {
			return nil, err
		}
		if run != nil && isActive(run.State) {
			active = append(active, run)
		}
	}
	_, err = decoder.Token()
	return active, err
}

// scanRestoreableDiskRuns returns the restoreable runs of sessions not cached in
// memory. The error joins I/O failures (permissions, unreadable directory,
// failed quarantine) that kept a session from being scanned; corrupt content is
// only logged, since it is not something the host can act on.
func (s *RunStore) scanRestoreableDiskRuns(cached map[string]bool) ([]RunRecord, error) {
	if s.root == "" {
		return nil, nil
	}
	files, err := os.ReadDir(s.root)
	if err != nil {
		if !os.IsNotExist(err) {
			slog.Warn("websocket recovery directory scan failed", "dir", s.root, "error", err)
			return nil, fmt.Errorf("scan websocket recovery directory: %w", err)
		}
		return nil, nil
	}
	var problems []error
	type recoveryFiles struct{ snapshot, journal string }
	groups := make(map[string]*recoveryFiles)
	excluded := make(map[string]bool, len(cached))
	for sessionID := range cached {
		excluded[fmt.Sprintf("%x", stableSessionHash(sessionID))] = true
	}
	for _, file := range files {
		name := file.Name()
		if file.IsDir() || strings.HasPrefix(name, ".") || strings.Contains(name, ".tmp.") {
			continue
		}
		extension := filepath.Ext(name)
		if extension != ".json" && extension != ".jsonl" {
			continue
		}
		base := strings.TrimSuffix(name, extension)
		if excluded[base] {
			continue
		}
		group := groups[base]
		if group == nil {
			group = &recoveryFiles{}
			groups[base] = group
		}
		path := filepath.Join(s.root, name)
		if extension == ".json" {
			group.snapshot = path
		} else {
			group.journal = path
		}
	}
	bases := make([]string, 0, len(groups))
	for base := range groups {
		bases = append(bases, base)
	}
	sort.Strings(bases)
	seen := make(map[string]bool, len(cached))
	for sessionID := range cached {
		seen[sessionID] = true
	}
	var result []RunRecord
	for _, base := range bases {
		group := groups[base]
		var metadata runRecoveryMetadata
		metadata.prefixMissing = group.snapshot == ""
		if group.snapshot != "" {
			var snapshotErr error
			metadata, snapshotErr = scanRunSnapshot(group.snapshot)
			if snapshotErr != nil {
				if !isRecoveryCorruption(snapshotErr) {
					// Permission, device or unsupported-version failures do not
					// show the file is damaged: leave it and report the error.
					slog.Warn("websocket recovery metadata scan failed", "file", base, "part", "snapshot", "error", snapshotErr)
					problems = append(problems, fmt.Errorf("websocket recovery snapshot %s: %w", base, snapshotErr))
					continue
				}
				// Left in place, the damaged snapshot makes every later load of
				// this session fail. An empty file is damage too: snapshots are
				// published by rename, so a zero-length one is a lost write.
				quarantine, renameErr := quarantineRecoveryFile(group.snapshot)
				if renameErr != nil {
					slog.Warn("websocket recovery could not quarantine corrupt snapshot", "file", base, "error", renameErr)
					problems = append(problems, fmt.Errorf("quarantine websocket snapshot %s: %w", base, renameErr))
					continue
				}
				slog.Warn("websocket recovery quarantined corrupt snapshot", "file", base, "quarantine", filepath.Base(quarantine), "error", snapshotErr)
				if group.journal == "" {
					continue
				}
				metadata = runRecoveryMetadata{prefixMissing: true}
			}
		}
		if metadata.sessionID != "" && seen[metadata.sessionID] {
			continue
		}
		if group.journal != "" {
			next, journalErr := scanRecoveryJournal(group.journal, metadata)
			if journalErr != nil {
				// A corrupt journal must not revive stale snapshot runs.
				slog.Warn("websocket recovery metadata scan failed", "file", base, "part", "journal", "error", journalErr)
				if !isRecoveryCorruption(journalErr) {
					problems = append(problems, fmt.Errorf("websocket recovery journal %s: %w", base, journalErr))
				}
				continue
			}
			metadata = next
		}
		if metadata.sessionID == "" || seen[metadata.sessionID] {
			continue
		}
		seen[metadata.sessionID] = true
		result = append(result, restoreableRunRecords(metadata.sessionID, metadata.runs)...)
	}
	return result, errors.Join(problems...)
}

type journalRecoveryRecord struct {
	version   int
	sessionID string
	sequence  uint64
	run       *RunRecord
	hasEvent  bool
}

// scanRecoveryJournal never decodes an event into Message or retains its Data.
// A decoder is reset at each commit newline, avoiding a whole JSONL record
// allocation and distinguishing a complete JSON object from a committed row.
func scanRecoveryJournal(path string, metadata runRecoveryMetadata) (runRecoveryMetadata, error) {
	file, err := os.Open(path)
	if err != nil {
		return metadata, err
	}
	defer file.Close()
	active := make(map[string]*RunRecord, len(metadata.runs))
	order := make([]string, 0, len(metadata.runs))
	for _, run := range metadata.runs {
		active[run.ID] = run
		order = append(order, run.ID)
	}
	var offset int64
	for {
		if _, err := file.Seek(offset, io.SeekStart); err != nil {
			return metadata, err
		}
		decoder := json.NewDecoder(file)
		record, readErr := scanJournalRecoveryRecord(decoder)
		if errors.Is(readErr, io.EOF) && decoder.InputOffset() == 0 {
			break
		}
		if readErr != nil {
			if !isRecoveryCorruption(readErr) {
				return metadata, readErr
			}
			if journalTailOnly(file, offset) {
				break
			}
			return metadata, corruptRecovery(fmt.Errorf("invalid websocket journal metadata at byte %d: %w", offset, readErr))
		}
		nextOffset, err := recoveryRecordEnd(file, offset+decoder.InputOffset())
		if errors.Is(err, io.EOF) {
			break
		} // final row lacks its commit newline
		if err != nil {
			if !isRecoveryCorruption(err) {
				return metadata, err
			}
			if journalTailOnly(file, offset) {
				break
			}
			return metadata, err
		}
		if metadata.sessionID == "" {
			metadata.sessionID = record.sessionID
		}
		if record.version != 1 || record.sessionID == "" || record.sessionID != metadata.sessionID || record.sequence == 0 || (record.run != nil) == record.hasEvent {
			return metadata, corruptRecovery(fmt.Errorf("invalid websocket journal metadata at byte %d", offset))
		}
		if record.run != nil && record.run.SessionID != record.sessionID {
			return metadata, corruptRecovery(errors.New("websocket journal run session mismatch"))
		}
		if metadata.prefixMissing {
			// The snapshot holding the earlier sequences is gone. Contiguity is
			// still enforced from this first record onward.
			metadata.sequence, metadata.prefixMissing = record.sequence-1, false
		}
		if record.sequence > metadata.sequence {
			if record.sequence != metadata.sequence+1 {
				return metadata, corruptRecovery(errors.New("websocket journal sequence gap"))
			}
			if record.run != nil {
				if isActive(record.run.State) {
					if active[record.run.ID] == nil {
						order = append(order, record.run.ID)
					}
					active[record.run.ID] = record.run
				} else {
					delete(active, record.run.ID)
				}
			}
			metadata.sequence = record.sequence
		}
		offset = nextOffset
	}
	metadata.runs = nil
	for _, id := range order {
		if run := active[id]; run != nil {
			metadata.runs = append(metadata.runs, run)
			delete(active, id)
		}
	}
	return metadata, nil
}

func scanJournalRecoveryRecord(decoder *json.Decoder) (journalRecoveryRecord, error) {
	var record journalRecoveryRecord
	if token, err := decoder.Token(); err != nil {
		return record, err
	} else if token != json.Delim('{') {
		return record, errors.New("expected websocket journal object")
	}
	for decoder.More() {
		key, err := decoder.Token()
		if err != nil {
			return record, err
		}
		switch key {
		case "version":
			err = decoder.Decode(&record.version)
		case "session_id":
			err = decoder.Decode(&record.sessionID)
		case "sequence":
			err = decoder.Decode(&record.sequence)
		case "run":
			err = decoder.Decode(&record.run)
		case "event":
			record.hasEvent = true
			err = skipJSONValue(decoder)
		default:
			err = skipJSONValue(decoder)
		}
		if err != nil {
			return record, err
		}
	}
	_, err := decoder.Token()
	return record, err
}

func recoveryRecordEnd(file *os.File, offset int64) (int64, error) {
	var one [1]byte
	for {
		if _, err := file.ReadAt(one[:], offset); err != nil {
			return offset, err
		}
		offset++
		if one[0] == '\n' {
			return offset, nil
		}
		if one[0] != ' ' && one[0] != '\t' && one[0] != '\r' {
			return offset, errors.New("websocket journal row lacks commit newline")
		}
	}
}

// A malformed final line is left untouched for the lazy full loader to repair.
// Any non-whitespace following that line makes corruption an interior failure.
func journalTailOnly(file *os.File, offset int64) bool {
	reader := io.NewSectionReader(file, offset, 1<<63-1-offset)
	var buffer [4096]byte
	haveNewline := false
	for {
		count, err := reader.Read(buffer[:])
		chunk := buffer[:count]
		if !haveNewline {
			if newline := bytes.IndexByte(chunk, '\n'); newline >= 0 {
				haveNewline = true
				chunk = chunk[newline+1:]
			} else {
				chunk = nil
			}
		}
		if haveNewline && len(bytes.TrimSpace(chunk)) != 0 {
			return false
		}
		if errors.Is(err, io.EOF) {
			return true
		}
		if err != nil {
			return false
		}
	}
}
