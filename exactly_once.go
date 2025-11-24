package main

import (
	"sync"
	"time"
)

// ReceivedTuple tracks a tuple that has been received but not yet processed
type ReceivedTuple struct {
	Tuple           *Tuple
	ReceivedAt      time.Time
	Processed       bool // True when all output tuples have been sent
	ExpectedOutputs int  // Number of output tuples expected (from command process)
	OutputCount     int  // Number of output tuples actually generated and sent
}

// SentTuple tracks a tuple that has been sent downstream
type SentTuple struct {
	Tuple       *Tuple
	SentAt      time.Time
	OriginalID  string // The ID of the received tuple that generated this output
	Destination string // Destination task address
}

// ExactlyOnceManager manages exactly-once semantics for a task
// Source tasks (stage 1) don't have receivedTuples
// Final stage tasks don't have sentTuples
type ExactlyOnceManager struct {
	receivedTuples map[string]*ReceivedTuple // Map of tuple ID to received tuple
	sentTuples     map[string]*SentTuple     // Map of tuple ID to sent tuple
	mu             sync.RWMutex              // Mutex for thread-safe access
	isSource       bool                      // True if this is a source task (no received tuples)
	isFinalStage   bool                      // True if this is the final stage (no sent tuples)
}

// NewExactlyOnceManager creates a new exactly-once manager
func NewExactlyOnceManager(isSource bool, isFinalStage bool) *ExactlyOnceManager {
	return &ExactlyOnceManager{
		receivedTuples: make(map[string]*ReceivedTuple),
		sentTuples:     make(map[string]*SentTuple),
		isSource:       isSource,
		isFinalStage:   isFinalStage,
	}
}

// AddReceivedTuple adds a tuple to the received tuples map
// Returns true if the tuple was added (not a duplicate), false if duplicate
func (eom *ExactlyOnceManager) AddReceivedTuple(tuple *Tuple) bool {
	if eom.isSource {
		// Source tasks don't track received tuples
		return true
	}

	eom.mu.Lock()
	defer eom.mu.Unlock()

	// Check for duplicate
	if _, exists := eom.receivedTuples[tuple.ID]; exists {
		LogInfo(true, "ExactlyOnce: Duplicate tuple received: ID=%s", tuple.ID)
		return false
	}

	// Add to received tuples
	eom.receivedTuples[tuple.ID] = &ReceivedTuple{
		Tuple:           tuple,
		ReceivedAt:      time.Now(),
		Processed:       false,
		ExpectedOutputs: 0, // Will be set when command process reports output count
		OutputCount:     0,
	}

	LogInfo(true, "ExactlyOnce: Added received tuple ID=%s (total received: %d)", tuple.ID, len(eom.receivedTuples))
	return true
}

// SetExpectedOutputCount sets the expected number of output tuples for a received tuple
// Returns true if all outputs have already been sent (and marks as processed)
func (eom *ExactlyOnceManager) SetExpectedOutputCount(tupleID string, count int) bool {
	if eom.isSource {
		return false
	}

	eom.mu.Lock()
	defer eom.mu.Unlock()

	if receivedTuple, exists := eom.receivedTuples[tupleID]; exists {
		receivedTuple.ExpectedOutputs = count
		LogInfo(true, "ExactlyOnce: Set expected output count for tuple ID=%s to %d (current output count: %d)",
			tupleID, count, receivedTuple.OutputCount)

		// Check if all outputs have already been sent
		if count > 0 && receivedTuple.OutputCount >= count {
			receivedTuple.Processed = true
			LogInfo(true, "ExactlyOnce: Marked received tuple ID=%s as processed (all %d outputs already sent)",
				tupleID, receivedTuple.OutputCount)
			return true
		} else if count == 0 {
			// No outputs expected - mark as processed immediately
			receivedTuple.Processed = true
			LogInfo(true, "ExactlyOnce: Marked received tuple ID=%s as processed (0 outputs expected)", tupleID)
			return true
		}
		return false
	} else {
		LogError(true, "ExactlyOnce: Cannot set expected output count for tuple ID=%s - not found", tupleID)
		return false
	}
}

// IncrementOutputCount increments the output count for a received tuple
// Returns true if all expected outputs have been sent (and marks as processed)
func (eom *ExactlyOnceManager) IncrementOutputCount(tupleID string) bool {
	if eom.isSource {
		return false
	}

	eom.mu.Lock()
	defer eom.mu.Unlock()

	if receivedTuple, exists := eom.receivedTuples[tupleID]; exists {
		receivedTuple.OutputCount++
		LogInfo(true, "ExactlyOnce: Incremented output count for tuple ID=%s to %d/%d",
			tupleID, receivedTuple.OutputCount, receivedTuple.ExpectedOutputs)

		// Check if all outputs have been sent
		if receivedTuple.ExpectedOutputs > 0 && receivedTuple.OutputCount >= receivedTuple.ExpectedOutputs {
			receivedTuple.Processed = true
			LogInfo(true, "ExactlyOnce: Marked received tuple ID=%s as processed (all %d outputs sent)",
				tupleID, receivedTuple.OutputCount)
			return true
		}
		return false
	} else {
		LogError(true, "ExactlyOnce: Cannot increment output count for tuple ID=%s - not found", tupleID)
		return false
	}
}

// AddSentTuple adds a tuple to the sent tuples map
// originalID is the ID of the received tuple that generated this output
func (eom *ExactlyOnceManager) AddSentTuple(tuple *Tuple, originalID string, destination string) {
	if eom.isFinalStage {
		// Final stage tasks don't track sent tuples (they write to file)
		return
	}

	eom.mu.Lock()
	defer eom.mu.Unlock()

	eom.sentTuples[tuple.ID] = &SentTuple{
		Tuple:       tuple,
		SentAt:      time.Now(),
		OriginalID:  originalID,
		Destination: destination,
	}

	LogInfo(true, "ExactlyOnce: Added sent tuple ID=%s (original: %s, destination: %s, total sent: %d)",
		tuple.ID, originalID, destination, len(eom.sentTuples))
}

// RemoveSentTuple removes a tuple from the sent tuples map (after receiving ACK)
func (eom *ExactlyOnceManager) RemoveSentTuple(tupleID string) {
	if eom.isFinalStage {
		return
	}

	eom.mu.Lock()
	defer eom.mu.Unlock()

	if sentTuple, exists := eom.sentTuples[tupleID]; exists {
		LogInfo(true, "ExactlyOnce: Removing sent tuple ID=%s (original: %s) after ACK", tupleID, sentTuple.OriginalID)
		delete(eom.sentTuples, tupleID)
	} else {
		LogError(true, "ExactlyOnce: Cannot remove sent tuple ID=%s - not found", tupleID)
	}
}

// GetReceivedTuple returns a received tuple by ID
func (eom *ExactlyOnceManager) GetReceivedTuple(tupleID string) (*ReceivedTuple, bool) {
	if eom.isSource {
		return nil, false
	}

	eom.mu.RLock()
	defer eom.mu.RUnlock()

	tuple, exists := eom.receivedTuples[tupleID]
	return tuple, exists
}

// GetSentTuple returns a sent tuple by ID
func (eom *ExactlyOnceManager) GetSentTuple(tupleID string) (*SentTuple, bool) {
	if eom.isFinalStage {
		return nil, false
	}

	eom.mu.RLock()
	defer eom.mu.RUnlock()

	tuple, exists := eom.sentTuples[tupleID]
	return tuple, exists
}

// GetStats returns statistics about the exactly-once manager
func (eom *ExactlyOnceManager) GetStats() (receivedCount int, sentCount int, unprocessedCount int) {
	eom.mu.RLock()
	defer eom.mu.RUnlock()

	receivedCount = len(eom.receivedTuples)
	sentCount = len(eom.sentTuples)

	unprocessedCount = 0
	for _, rt := range eom.receivedTuples {
		if !rt.Processed {
			unprocessedCount++
		}
	}

	return receivedCount, sentCount, unprocessedCount
}
