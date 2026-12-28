package sources

import (
	"bufio"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/5amCurfew/xtkt/lib"
	"github.com/5amCurfew/xtkt/models"
)

func TestStreamJSONLRecordsLongLines(t *testing.T) {
	large := strings.Repeat("é", bufio.MaxScanTokenSize)
	input := strings.Join([]string{
		`{"value":"before"}`,
		`{"value":"` + large + `"}`,
		`{invalid}`,
		`{"value":"after"}`,
	}, "\r\n") // No newline after the last record.
	path := filepath.Join(t.TempDir(), "records.jsonl")
	if err := os.WriteFile(path, []byte(input), 0600); err != nil {
		t.Fatal(err)
	}

	records := collectJSONLRecords(t, path)
	want := []string{"before", large, "after"}
	if len(records) != len(want) {
		t.Fatalf("got %d records, want %d", len(records), len(want))
	}
	for i, value := range want {
		if records[i]["value"] != value {
			t.Errorf("record %d has unexpected contents", i)
		}
	}
}

func collectJSONLRecords(t *testing.T, path string) []map[string]interface{} {
	t.Helper()
	done := make(chan error)
	go func() {
		done <- StreamJSONLRecords(&models.StreamConfig{URL: path})
	}()

	var records []map[string]interface{}
	for {
		select {
		case record := <-lib.ExtractedChan:
			records = append(records, record)
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			return records
		}
	}
}
