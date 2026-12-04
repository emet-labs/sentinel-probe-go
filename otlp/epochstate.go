package otlp

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"regexp"
	"strconv"
	"strings"
)

// An epoch state file keeps the sealed Sequence Epoch of one run for the next
// one, so a clean restart declares it as its predecessor and needs no
// rearm-activation (EME-490). Use one file per source and process, on storage
// that outlives the process, and delete it if Sentinel's store is reset.

var savedEpoch = regexp.MustCompile(`^[1-9][0-9]{0,18}$`)

// TakeSealedEpoch reads and removes the file at path. Pass the result as the
// allocator's PreviousEpoch. It is nil when there is no file. On an error the
// run claims no predecessor.
func TakeSealedEpoch(path string) (*uint64, error) {
	content, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("otlp: epoch state: %w", err)
	}
	// Removed before use: a claim that cannot be consumed is not made.
	if err := os.Remove(path); err != nil {
		return nil, fmt.Errorf("otlp: epoch state: %w", err)
	}
	text := strings.TrimSpace(string(content))
	if !savedEpoch.MatchString(text) {
		return nil, fmt.Errorf("otlp: epoch state: unreadable content in %s", path)
	}
	epoch, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("otlp: epoch state: %w", err)
	}
	return &epoch, nil
}

// SaveSealedEpoch writes the current epoch to path if it is sealed with
// attempted == last_emitted == complete_through and reports, the result of the
// heartbeat's Shutdown, show Sentinel accepted that close. It reports whether
// it wrote the file. Call it after the span exporter has shut down, and pass
// the allocator's Declaration from after that.
func SaveSealedEpoch(path string, declared SequenceDeclaration, reports []CompletenessReport) (bool, error) {
	if declared.SealedAt == nil || declared.CompleteThrough != declared.LastEmitted || declared.Attempted != declared.LastEmitted {
		return false, nil
	}
	closed := false
	for _, report := range reports {
		if !report.Accepted {
			return false, nil
		}
		closed = closed || (report.SequenceEpoch == declared.Epoch && report.CompleteThrough == declared.LastEmitted)
	}
	if !closed {
		return false, nil
	}
	temporary := path + ".tmp"
	if err := os.WriteFile(temporary, []byte(strconv.FormatUint(declared.Epoch, 10)+"\n"), 0o600); err != nil {
		return false, fmt.Errorf("otlp: epoch state: %w", err)
	}
	if err := os.Rename(temporary, path); err != nil {
		return false, fmt.Errorf("otlp: epoch state: %w", err)
	}
	return true, nil
}
