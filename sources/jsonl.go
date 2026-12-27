package sources

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	lib "github.com/5amCurfew/xtkt/lib"
	"github.com/5amCurfew/xtkt/models"
	log "github.com/sirupsen/logrus"
)

// StreamJSONLRecords streams records from a JSON Lines (JSONL) file
func StreamJSONLRecords(config *models.StreamConfig) error {
	url := config.URL

	var reader *bufio.Reader

	switch {
	case strings.HasPrefix(url, "http"):
		response, err := http.Get(url)
		if err != nil {
			return fmt.Errorf("http.Get failed: %w", err)
		}
		defer response.Body.Close()
		reader = bufio.NewReader(response.Body)

	default:
		file, err := os.Open(url)
		if err != nil {
			return fmt.Errorf("os.Open failed: %w", err)
		}
		defer file.Close()
		reader = bufio.NewReader(file)
	}

	// Read one complete record at a time, including lines larger than
	// bufio.Scanner's token limit and a final line without a newline.
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil && err != io.EOF {
			return fmt.Errorf("error scanning JSONL: %w", err)
		}

		if len(line) > 0 {
			var record map[string]interface{}
			if err := json.Unmarshal(line, &record); err != nil {
				log.WithFields(log.Fields{
					"error": err,
					"url":   url,
				}).Warn("jsonl record decode failed; not emitting")
			} else {
				lib.ExtractedChan <- record
			}
		}

		if err == io.EOF {
			return nil
		}
	}
}
