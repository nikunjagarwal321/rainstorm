package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"
)

// Tuple represents a data tuple (same structure as in task.go)
type Tuple struct {
	ID         string
	Key        string
	Value      string
	Timestamp  time.Time
	BatchID    string
	SenderID   string
	TaskID     string
	OriginalID string // Original input tuple ID that generated this output
}

func main() {
	// Check for pattern argument
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "Usage: %s <pattern>\n", os.Args[0])
		fmt.Fprintf(os.Stderr, "Example: %s \"ERROR\"\n", os.Args[0])
		os.Exit(1)
	}

	pattern := os.Args[1]
	scanner := bufio.NewScanner(os.Stdin)

	// Read lines from stdin
	for scanner.Scan() {
		line := scanner.Text()

		// Skip empty lines
		if len(line) == 0 {
			continue
		}

		// Parse JSON tuple
		var tuple Tuple
		if err := json.Unmarshal([]byte(line), &tuple); err != nil {
			// If it's not valid JSON, check if the line itself contains the pattern
			if strings.Contains(line, pattern) {
				fmt.Println(line)
			}
			continue
		}

		// Check if the tuple's Value contains the pattern (case-sensitive)
		// Also check Key in case the pattern is in the key
		outputTuples := make([]Tuple, 0)

		if strings.Contains(tuple.Value, pattern) || strings.Contains(tuple.Key, pattern) {
			// Set OriginalID to track which input tuple generated this output
			if tuple.OriginalID == "" {
				tuple.OriginalID = tuple.ID
			}
			// Add tuple to output array (filter passes through)
			outputTuples = append(outputTuples, tuple)
		}
		// If pattern doesn't match, outputTuples remains empty (filtered out)

		// Output structured format with OriginalTupleId and OutputTuples
		output := map[string]interface{}{
			"OriginalTupleId": tuple.ID,
			"OutputTuples":    outputTuples,
		}

		outputJSON, err := json.Marshal(output)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error marshaling output: %v\n", err)
			continue
		}

		// Write to stdout (one line per input tuple)
		fmt.Println(string(outputJSON))
	}

	// Check for scanner errors
	if err := scanner.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "Error reading from stdin: %v\n", err)
		os.Exit(1)
	}
}
