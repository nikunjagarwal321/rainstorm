package main

import (
	"sync"
	"time"
)

// retry interval for resending unacked tuples
const exactlyOnceRetryInterval = 2 * time.Second

// ReceivedTuple tracks minimal metadata for a received tuple (no full payload),
// identified only by its ID and sender.s
type ReceivedTuple struct {
	TupleID  string
	SenderID string
}

type ProcessedTuple struct {
	ReceivedTuple *ReceivedTuple
	ToSendTuple   *SentTuple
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
	// walFileName is the HyDFS WAL file name for this task (e.g., "wal-<taskID>.log").
	walFileName string
	// writeBuffer keeps JSON-encoded log bytes in memory before (or as) they are
	// written to the WAL file. This can later be used for batched durable writes
	// or for driving batched ACK decisions.
	writeBuffer []byte
	nm          *NodeManager
	task        *Task
}

// NewExactlyOnceManager creates a new exactly-once manager. The NodeManager and
// task parameters are optional and are only needed for non-source tasks that
// need to send ACKs upstream after WAL records are durably flushed.
func NewExactlyOnceManager(isSource bool, isFinalStage bool, nm *NodeManager, task *Task) *ExactlyOnceManager {
	walName := ""
	if task != nil {
		walName = "wal-" + task.TaskID + ".log"
	}

	eom := &ExactlyOnceManager{
		receivedTuples: make(map[string]*ReceivedTuple),
		sentTuples:     make(map[string]*SentTuple),
		isSource:       isSource,
		isFinalStage:   isFinalStage,
		walFileName:    walName,
		writeBuffer:    make([]byte, 0),
		nm:             nm,
		task:           task,
	}

	// Best-effort restoration of state from existing logs. This is safe to call
	// even when logs are empty or partially written; errors are logged and
	// ignored so that the task can still start.
	eom.restoreFromLogs()

	// Start a background retry loop for resending unacked output tuples.
	// This only runs for non-final stages (since final stage tasks don't send).
	if !eom.isFinalStage {
		eom.startRetryLoop()
	}

	return eom
}

func (eom *ExactlyOnceManager) IsDuplicate(tuple *Tuple) bool {
	if _, exists := eom.receivedTuples[tuple.ID]; exists {
		LogInfo(true, "ExactlyOnce: Duplicate tuple received: ID=%s", tuple.ID)
		return true
	}
	return false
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

	st := &SentTuple{
		Tuple:       tuple,
		SentAt:      time.Now(),
		OriginalID:  originalID,
		Destination: destination,
	}

	// TODO : remove from here. check
	eom.sentTuples[tuple.ID] = st

	// Write a SENT record to the logFile
	eom.logRecord("SENT", tuple.ID, st)

	LogInfo(true, "ExactlyOnce: Added sent tuple ID=%s (original: %s, destination: %s, total sent: %d)",
		tuple.ID, originalID, destination, len(eom.sentTuples))
}

// RemoveSentTuple removes a tuple from the sent tuples map (after receiving ACK)
func (eom *ExactlyOnceManager) PushAckToBuffer(tupleID string) {
	if eom.isFinalStage {
		return
	}
	eom.mu.Lock()
	defer eom.mu.Unlock()

	// Write an ACK record to the log
	eom.logRecord("ACK", tupleID, nil)
}

func (eom *ExactlyOnceManager) RemoveACKedTuple(tupleID string) {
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

// startAckFlushLoop starts a background goroutine that, once per second,
// sends ACKs for all fully-processed tuples via ackCallback.
func (eom *ExactlyOnceManager) sendAckForTuples() {

	// For all the tuples in the function parameter
	go eom.nm.server.sendACKForTuple(rt.TupleID, rt.SenderID, eom.task)
}

// RetryPendingSends iterates over sentTuples and retries any tuple whose last
// send time is older than retryInterval. The actual send logic is provided by
// the caller via the send callback. This method is safe to call concurrently
// with other ExactlyOnceManager operations.
// TODO: i see we are passing function in param. make sure how it is being used
func (eom *ExactlyOnceManager) RetryPendingSends(retryInterval time.Duration, send func(*SentTuple) error) {
	if eom.isFinalStage || send == nil {
		return
	}

	eom.mu.Lock()
	now := time.Now()
	var toRetry []*SentTuple
	for _, st := range eom.sentTuples {
		// If we haven't waited long enough since last send, skip for now.
		if now.Sub(st.SentAt) < retryInterval {
			continue
		}
		// Update the last sent time so we don't immediately retry again.
		st.SentAt = now
		toRetry = append(toRetry, st)
	}
	eom.mu.Unlock()

	for _, st := range toRetry {
		if err := send(st); err != nil {
			LogError(true, "ExactlyOnce: Retry send failed for tuple ID=%s to %s: %v", st.Tuple.ID, st.Destination, err)
		} else {
			LogInfo(false, "ExactlyOnce: Retried send for tuple ID=%s to %s", st.Tuple.ID, st.Destination)
		}
	}
}

func (eom *ExactlyOnceManager) startRetryLoop() {
	go func() {
		ticker := time.NewTicker(exactlyOnceRetryInterval)
		defer ticker.Stop()

		for range ticker.C {
			eom.RetryPendingSends(exactlyOnceRetryInterval, func(st *SentTuple) error {

				if st == nil || st.Tuple == nil || st.Destination == "" {
					return nil
				}

				// Recompute destination (autoscale aware)
				taskID, addr := resolveWithAutoscale(st.Tuple.Key, st.Tuple.TaskID, st.Destination,
					eom.nm, eom.task, eom.isSource)

				st.Tuple.TaskID = taskID

				if err := sendTracked(addr, st.Tuple, eom, st.OriginalID); err != nil {
					LogError(true, "ExactlyOnce: Retry failed for %s: %v", st.Tuple.ID, err)
					return err
				}

				LogInfo(true, "ExactlyOnce: Retried %s to %s", st.Tuple.ID, addr)
				return nil
			})
		}
	}()
}
