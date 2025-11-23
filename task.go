package main

import (
	"os"
	"sync"
	"time"
)

// Tuple represents a data tuple flowing through the streaming topology
type Tuple struct {
	ID        string    // Unique tuple identifier
	Key       string    // Tuple key
	Value     string    // Tuple value
	Timestamp time.Time // Timestamp when tuple was created
	BatchID   string    // Optional batch ID for batching
	SenderID  string    // Upstream task ID that sent this tuple
}

// TaskStatus represents the current status of a task (as integer enum)
type TaskStatus int

const (
	TaskInitializing TaskStatus = iota
	TaskRunning
	TaskFailed
	TaskStopped
)

// ProcessFunc is a function that processes a tuple and returns output tuples
type ProcessFunc func(*Tuple) ([]*Tuple, error)

// Task represents a single task in the streaming topology
type Task struct {
	TaskID        string            // Unique task identifier
	Stage         int               // Stage number this task belongs to
	NodeID        string            // Node hosting this task
	Port          int               // Port to listen for incoming tuples
	InputTasks    map[string]string // Upstream taskID -> "Node:Port" (for ACKs)
	OutputTargets map[string]string // Downstream taskID -> "Node:Port"
	InFlight      map[string]*Tuple // Map of tuple ID to tuple for exactly-once tracking
	ProcessFunc   ProcessFunc       // Function to process tuples
	HydfsLogPath  string            // Path to HyDFS log file
	ExactlyOnce   bool              // Enable exactly-once semantics
	AutoscaleMode bool              // Enable autoscaling for this task
	Process       *os.Process       // Process running the task listener
	PID           int               // Process ID of the task listener
	Mutex         sync.Mutex        // Mutex for thread-safe access
}

// NewTask creates a new task instance
func NewTask(taskID string, stage int) *Task {
	return &Task{
		TaskID:        taskID,
		Stage:         stage,
		InputTasks:    make(map[string]string),
		OutputTargets: make(map[string]string),
		InFlight:      make(map[string]*Tuple),
		ExactlyOnce:   false,
		AutoscaleMode: false,
	}
}

// AddInputTask adds an upstream task with its node:port address (for ACKs)
func (t *Task) AddInputTask(taskID string, nodePort string) {
	t.Mutex.Lock()
	defer t.Mutex.Unlock()
	t.InputTasks[taskID] = nodePort
}

// AddOutputTarget adds a downstream task target
func (t *Task) AddOutputTarget(taskID string, nodePort string) {
	t.Mutex.Lock()
	defer t.Mutex.Unlock()
	t.OutputTargets[taskID] = nodePort
}

// SetProcessFunc sets the processing function for this task
func (t *Task) SetProcessFunc(fn ProcessFunc) {
	t.Mutex.Lock()
	defer t.Mutex.Unlock()
	t.ProcessFunc = fn
}
