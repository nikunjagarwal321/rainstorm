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

		// Transform the Value field: split by comma and output fields 1-3 as separate tuples
		fields := strings.Split(tuple.Value, ",")

		// Determine how many fields to output (up to 3)
		numFields := len(fields)
		if numFields > 3 {
			numFields = 3
		}

		// Create array of output tuples
		outputTuples := make([]Tuple, 0, numFields)

		if numFields > 0 {
			// Output each of the first 3 fields as a separate tuple
			for i := 0; i < numFields; i++ {
				// Create a new tuple for each field
				outputTuple := Tuple{
					ID:        fmt.Sprintf("%s-%d", tuple.ID, i), // Unique ID for each output tuple
					Key:       tuple.Key,
					Value:     strings.TrimSpace(fields[i]), // Each field becomes a separate tuple value
					Timestamp: tuple.Timestamp,
					BatchID:   tuple.BatchID,
					SenderID:  tuple.SenderID,
					TaskID:    tuple.TaskID,
				}
				outputTuples = append(outputTuples, outputTuple)
			}
		}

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
