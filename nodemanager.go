package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
)

// TaskMetrics represents metrics for a task
type TaskMetrics struct {
	TaskID          string
	TuplesProcessed int64
	TuplesSent      int64
	TuplesReceived  int64
	Latency         float64 // Average processing latency in ms
	Throughput      float64 // Tuples per second
}

// TaskInfo represents minimal task information needed by NodeManager for management
// Full task context is stored in the separate process and config file
type TaskInfo struct {
	TaskID  string      // Task identifier
	PID     int         // Process ID of the task listener
	Port    int         // Port the task is listening on
	Process *os.Process // Process handle
	TaskDir string      // Task directory path
}

// NodeManager manages all tasks running on a single node
type NodeManager struct {
	NodeID     string                  // Node identifier
	TaskInfos  map[string]*TaskInfo    // Map of task ID to TaskInfo (minimal management info)
	TaskStatus map[string]TaskStatus   // Map of task ID to TaskStatus
	Metrics    map[string]*TaskMetrics // Map of task ID to TaskMetrics
	LeaderConn interface{}             // gRPC client connection to leader (will be *grpc.ClientConn later)
	server     *Server                 // Reference to the server
	mu         sync.RWMutex            // Mutex for thread-safe access
}

// NewNodeManager creates a new node manager instance
func NewNodeManager(nodeID string, server *Server) *NodeManager {
	return &NodeManager{
		NodeID:     nodeID,
		TaskInfos:  make(map[string]*TaskInfo),
		TaskStatus: make(map[string]TaskStatus),
		Metrics:    make(map[string]*TaskMetrics),
		LeaderConn: nil,
		server:     server,
	}
}

// InitializeTasks initializes tasks on this node based on topology and assignments (RPC entry point)
func (nm *NodeManager) InitializeTasks(topology *Topology, assignments map[string]string, sourceDir string, inputRate int) error {
	nm.mu.Lock()
	defer nm.mu.Unlock()

	LogInfo(true, "NodeManager: Initializing tasks from topology on node %s", nm.NodeID)

	// Find all tasks assigned to this node
	for taskID, nodeAddr := range assignments {
		if nodeAddr == nm.NodeID {
			// Find the task in the topology
			task, exists := topology.GetTask(taskID)
			if !exists {
				return fmt.Errorf("task %s not found in topology", taskID)
			}

			// Initialize this task (create directories, WAL, checkpoint, start process)
			// Full task context is saved to config file, not stored in NodeManager
			taskInfo, err := nm.initializeTask(task, sourceDir, inputRate)
			if err != nil {
				return fmt.Errorf("failed to initialize task %s: %w", taskID, err)
			}

			nm.TaskInfos[taskID] = taskInfo
			nm.TaskStatus[taskID] = TaskInitializing
			LogInfo(true, "NodeManager: Initialized task %s (stage: %d, PID: %d)", taskID, task.Stage, taskInfo.PID)
		}
	}

	return nil
}

// initializeTask performs per-task initialization:
// 1. Create task directory/context
// 2. Allocate state directory
// 3. Allocate WAL file (if exactly-once)
// 4. Restore from checkpoint, if exists
// 5. Start to listen on the given port (as separate process)
// Returns TaskInfo with minimal management info (PID, Port, etc.)
func (nm *NodeManager) initializeTask(task *Task, sourceDir string, inputRate int) (*TaskInfo, error) {
	// Step 1: Create task directory/context
	taskDir := nm.getTaskDirectory(task.TaskID)

	// Convert to absolute path to ensure consistency
	absTaskDir, err := filepath.Abs(taskDir)
	if err != nil {
		return nil, fmt.Errorf("failed to get absolute path for task directory: %w", err)
	}

	if err := os.MkdirAll(absTaskDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create task directory %s: %w", absTaskDir, err)
	}
	LogInfo(true, "NodeManager: Created task directory: %s", absTaskDir)

	// Step 2: Allocate state directory
	stateDir := filepath.Join(absTaskDir, "state")
	if err := os.MkdirAll(stateDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create state directory %s: %w", stateDir, err)
	}
	LogInfo(true, "NodeManager: Created state directory: %s", stateDir)

	// Step 3: Allocate WAL file (if exactly-once)
	if task.ExactlyOnce {
		walPath := filepath.Join(absTaskDir, "wal.log")
		walFile, err := os.OpenFile(walPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
		if err != nil {
			return nil, fmt.Errorf("failed to create WAL file %s: %w", walPath, err)
		}
		walFile.Close()
		LogInfo(true, "NodeManager: Created WAL file: %s", walPath)
	}

	// Step 4: Restore from checkpoint, if exists
	checkpointPath := filepath.Join(stateDir, "checkpoint")
	if _, err := os.Stat(checkpointPath); err == nil {
		// Checkpoint exists, restore from it
		// TODO: Implement checkpoint restoration logic
		LogInfo(true, "NodeManager: Checkpoint found at %s, restoring...", checkpointPath)
		// For now, just log that checkpoint exists
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("failed to check checkpoint file: %w", err)
	}

	// Step 5: Start to listen on the given port (as separate process)
	process, pid, err := nm.startTaskListener(task, sourceDir, inputRate)
	if err != nil {
		return nil, fmt.Errorf("failed to start listener process on port %d: %w", task.Port, err)
	}

	// Create TaskInfo with only management info needed by NodeManager
	taskInfo := &TaskInfo{
		TaskID:  task.TaskID,
		PID:     pid,
		Port:    task.Port,
		Process: process,
		TaskDir: absTaskDir,
	}

	LogInfo(true, "NodeManager: Task %s listener started as process PID=%d on port %d", task.TaskID, pid, task.Port)

	return taskInfo, nil
}

// startTaskListener creates a separate process to listen on the task's port
func (nm *NodeManager) startTaskListener(task *Task, sourceDir string, inputRate int) (*os.Process, int, error) {
	// Get the current executable path
	execPath, err := os.Executable()
	if err != nil {
		return nil, 0, fmt.Errorf("failed to get executable path: %w", err)
	}

	taskDir := nm.getTaskDirectory(task.TaskID)

	// Convert to absolute path to avoid issues with relative paths in child process
	absTaskDir, err := filepath.Abs(taskDir)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to get absolute path for task directory: %w", err)
	}

	// Save task context to a file so the child process can load it
	taskConfigPath := filepath.Join(absTaskDir, "task_config.json")
	err = nm.saveTaskConfig(task, taskConfigPath, sourceDir, inputRate)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to save task config: %w", err)
	}

	// Build command to start task listener process
	// Format: ./rainstorm task-listener <taskConfigPath>
	// Use absolute path for config file to ensure it can be found
	cmd := exec.Command(execPath, "task-listener", taskConfigPath)

	// Set up process attributes
	cmd.Dir = absTaskDir
	cmd.Stdout = os.Stdout // TODO: Redirect to task log file
	cmd.Stderr = os.Stderr // TODO: Redirect to task log file

	// Start the process
	err = cmd.Start()
	if err != nil {
		return nil, 0, fmt.Errorf("failed to start task listener process: %w", err)
	}

	process := cmd.Process
	pid := process.Pid

	LogInfo(true, "NodeManager: Started task listener process for task %s with PID=%d", task.TaskID, pid)

	return process, pid, nil
}

// TaskConfig represents the serializable task configuration
type TaskConfig struct {
	TaskID        string            `json:"task_id"`
	Stage         int               `json:"stage"`
	NodeID        string            `json:"node_id"`
	Port          int               `json:"port"`
	InputTasks    map[string]string `json:"input_tasks"`    // Upstream taskID -> "Node:Port"
	OutputTargets map[string]string `json:"output_targets"` // Downstream taskID -> "Node:Port"
	HydfsLogPath  string            `json:"hydfs_log_path"`
	ExactlyOnce   bool              `json:"exactly_once"`
	AutoscaleMode bool              `json:"autoscale_mode"`
	TaskDir       string            `json:"task_dir"`
	SourceDir     string            `json:"source_dir"` // HyDFS source directory (for stage 0)
	InputRate     int               `json:"input_rate"` // Tuples per second (for rate limiting)
}

// saveTaskConfig saves task configuration to a JSON file
func (nm *NodeManager) saveTaskConfig(task *Task, configPath string, sourceDir string, inputRate int) error {
	// Extract taskDir from configPath (parent directory)
	taskDir := filepath.Dir(configPath)

	// Convert SourceDir to absolute path if it's relative
	// This ensures the child process can find it regardless of its working directory
	absSourceDir := sourceDir
	if sourceDir != "" {
		// If it's a relative path, make it absolute
		if !filepath.IsAbs(sourceDir) {
			// Try to resolve relative to the server's working directory or current directory
			var err error
			absSourceDir, err = filepath.Abs(sourceDir)
			if err != nil {
				// If absolute conversion fails, log warning but keep original
				LogError(true, "NodeManager: Failed to convert SourceDir to absolute path: %v, using original: %s", err, sourceDir)
				absSourceDir = sourceDir
			}
		}
	}

	config := TaskConfig{
		TaskID:        task.TaskID,
		Stage:         task.Stage,
		NodeID:        task.NodeID,
		Port:          task.Port,
		InputTasks:    make(map[string]string),
		OutputTargets: make(map[string]string),
		HydfsLogPath:  task.HydfsLogPath,
		ExactlyOnce:   task.ExactlyOnce,
		AutoscaleMode: task.AutoscaleMode,
		TaskDir:       taskDir,
		SourceDir:     absSourceDir,
		InputRate:     inputRate,
	}

	// Copy maps
	for k, v := range task.InputTasks {
		config.InputTasks[k] = v
	}
	for k, v := range task.OutputTargets {
		config.OutputTargets[k] = v
	}

	// Serialize to JSON
	data, err := json.MarshalIndent(config, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal task config: %w", err)
	}

	// Write to file
	err = os.WriteFile(configPath, data, 0644)
	if err != nil {
		return fmt.Errorf("failed to write task config file: %w", err)
	}

	LogInfo(true, "NodeManager: Saved task config to %s", configPath)
	return nil
}

// getTaskDirectory returns the directory path for a task
func (nm *NodeManager) getTaskDirectory(taskID string) string {
	// Use server's LocalDirectory as base, create tasks subdirectory
	baseDir := nm.server.LocalDirectory
	if baseDir == "" {
		// Fallback if LocalDirectory not set
		baseDir = "./localdirectory"
	}
	return filepath.Join(baseDir, "tasks", taskID)
}

// UpdateTaskStatus updates the status of a task
func (nm *NodeManager) UpdateTaskStatus(taskID string, status TaskStatus) {
	nm.mu.Lock()
	defer nm.mu.Unlock()

	if _, exists := nm.TaskInfos[taskID]; !exists {
		LogError(true, "NodeManager: Task %s not found for status update", taskID)
		return
	}

	nm.TaskStatus[taskID] = status
	LogInfo(true, "NodeManager: Updated task %s status to %d", taskID, status)
}

// SendMetricsToLeader sends task metrics to the leader
func (nm *NodeManager) SendMetricsToLeader() error {
	nm.mu.RLock()
	defer nm.mu.RUnlock()

	// TODO: Implement metrics reporting to leader via gRPC
	LogInfo(true, "NodeManager: Sending metrics to leader for %d tasks", len(nm.Metrics))

	return nil
}

// UpdateRouting updates routing information for tasks based on topology changes
func (nm *NodeManager) UpdateRouting(topology *Topology) error {
	nm.mu.Lock()
	defer nm.mu.Unlock()

	// TODO: Update OutputTargets for all tasks based on new topology
	LogInfo(true, "NodeManager: Updating routing for tasks based on topology %s", topology.JobID)

	return nil
}

// GetTaskInfo returns task info by ID
func (nm *NodeManager) GetTaskInfo(taskID string) (*TaskInfo, bool) {
	nm.mu.RLock()
	defer nm.mu.RUnlock()
	taskInfo, exists := nm.TaskInfos[taskID]
	return taskInfo, exists
}

// GetAllTaskInfos returns all task infos on this node
func (nm *NodeManager) GetAllTaskInfos() map[string]*TaskInfo {
	nm.mu.RLock()
	defer nm.mu.RUnlock()

	result := make(map[string]*TaskInfo)
	for id, taskInfo := range nm.TaskInfos {
		result[id] = taskInfo
	}
	return result
}

// StartStreaming starts all tasks on this node
func (nm *NodeManager) StartStreaming() error {
	nm.mu.Lock()
	defer nm.mu.Unlock()

	LogInfo(true, "NodeManager: Starting streaming for %d tasks", len(nm.TaskInfos))

	for taskID, taskInfo := range nm.TaskInfos {
		status := nm.TaskStatus[taskID]
		if status != TaskInitializing {
			return fmt.Errorf("task %s is not ready (status: %d)", taskID, status)
		}

		// Update task status to running
		nm.TaskStatus[taskID] = TaskRunning

		// Task process is already running (started in initializeTask)
		// The separate process will handle tuple processing
		LogInfo(true, "NodeManager: Task %s (PID: %d) is now running", taskID, taskInfo.PID)
	}

	return nil
}
