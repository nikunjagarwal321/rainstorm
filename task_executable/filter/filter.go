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
	ID        string
	Key       string
	Value     string
	Timestamp time.Time
	BatchID   string
	SenderID  string
	TaskID    string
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
		if strings.Contains(tuple.Value, pattern) || strings.Contains(tuple.Key, pattern) {
			// Marshal back to JSON and write to stdout
			outputJSON, err := json.Marshal(tuple)
			if err != nil {
				fmt.Fprintf(os.Stderr, "Error marshaling tuple: %v\n", err)
				continue
			}

			// Write to stdout (one tuple per line)
			fmt.Println(string(outputJSON))
		}
	}

	// Check for scanner errors
	if err := scanner.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "Error reading from stdin: %v\n", err)
		os.Exit(1)
	}
}
