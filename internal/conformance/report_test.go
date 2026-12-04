package conformance

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"testing"
)

// The executed-vector report (#489). With SENTINEL_CONFORMANCE_REPORT_DIR set, a conformance
// test writes <dir>/go/<suite kind>/<part>.json once it has passed every case it lists;
// tools/check-probe-sdk-conformance.py --executed counts the ids. Unset, nothing is written.
// Go records the variable in its test cache key, so a fresh directory re-runs this package.

var reportPart = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

func writeReport(t *testing.T, suiteKind, part, formatVersion string, executed []string) {
	t.Helper()
	root := os.Getenv("SENTINEL_CONFORMANCE_REPORT_DIR")
	if root == "" || t.Failed() {
		return
	}
	if !reportPart.MatchString(part) {
		t.Fatalf("bad report part %q", part)
	}
	var manifest struct {
		FormatVersion string `json:"format_version"`
	}
	raw, err := os.ReadFile(filepath.Join(fixtureRoot(t), "manifest-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatal(err)
	}
	if executed == nil {
		executed = []string{}
	}
	body, err := json.Marshal(struct {
		ManifestVersion string   `json:"manifest_version"`
		FormatVersion   string   `json:"format_version"`
		Executed        []string `json:"executed"`
	}{manifest.FormatVersion, formatVersion, executed})
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "go", suiteKind)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	temporary := filepath.Join(dir, "."+part+"."+strconv.Itoa(os.Getpid())+".tmp")
	if err := os.WriteFile(temporary, body, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(temporary, filepath.Join(dir, part+".json")); err != nil {
		t.Fatal(err)
	}
}

// runVector runs one vector as a subtest and reports whether it ran to completion and passed.
// t.Run alone is not enough: it returns true for a subtest a -run pattern filtered out, and
// for one that skipped, so neither may count as executed. f returning normally (a plain
// return included) sets ran; t.Fatal and t.Skip end the goroutine before it.
func runVector(t *testing.T, name string, f func(t *testing.T)) bool {
	t.Helper()
	ran := false
	passed := t.Run(name, func(t *testing.T) {
		f(t)
		ran = true
	})
	return passed && ran
}
