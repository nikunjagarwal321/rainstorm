package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// Tuple represents a data tuple (same structure as in task.go)
// Note: Go's default JSON marshaling uses capitalized field names
type Tuple struct {
	ID        string
	Key       string
	Value     string
	Timestamp time.Time
	BatchID   string
	SenderID  string
	TaskID    string
}

func main() {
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
			// If it's not valid JSON, just pass it through as-is
			fmt.Println(line)
			continue
		}

		// Process the tuple (simple pass-through: read and write)
		// In a real implementation, this would do actual processing
		// For now, we just pass it through

		// Marshal back to JSON and write to stdout
		outputJSON, err := json.Marshal(tuple)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error marshaling tuple: %v\n", err)
			continue
		}

		// Write to stdout (one tuple per line)
		fmt.Println(string(outputJSON))
	}

	// Check for scanner errors
	if err := scanner.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "Error reading from stdin: %v\n", err)
		os.Exit(1)
	}
}

