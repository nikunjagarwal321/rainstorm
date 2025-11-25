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
			// If it's not valid JSON, try to transform it as a comma-separated line
			fields := strings.Split(line, ",")
			if len(fields) >= 3 {
				// Output fields 1-3 (indices 0, 1, 2)
				transformed := strings.Join(fields[0:3], ",")
				fmt.Println(transformed)
			} else {
				// Pass through if not enough fields
				fmt.Println(line)
			}
			continue
		}

		// Transform the Value field: extract fields 1-3 (comma-separated)
		fields := strings.Split(tuple.Value, ",")
		if len(fields) >= 3 {
			// Extract fields 1-3 (indices 0, 1, 2)
			transformedValue := strings.Join(fields[0:3], ",")
			tuple.Value = transformedValue
		} else if len(fields) > 0 {
			// If less than 3 fields, use what we have
			tuple.Value = strings.Join(fields, ",")
		}
		// If no commas, keep the original value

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
