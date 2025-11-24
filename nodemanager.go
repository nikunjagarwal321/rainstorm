package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"time"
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

// TaskInfo represents task information needed by NodeManager for management
type TaskInfo struct {
	TaskID  string         // Task identifier
	Task    *Task          // Reference to the task
	PID     int            // Process ID of the command process
	Process *os.Process    // Process handle
	TaskDir string         // Task directory path
	Stdin   io.WriteCloser // Stdin pipe writer for sending tuples to the process
	Stdout  io.ReadCloser  // Stdout pipe reader for reading tuples from the process
}

// NodeManager manages all tasks running on a single node
type NodeManager struct {
	NodeID          string                  // Node identifier
	TaskInfos       map[string]*TaskInfo    // Map of task ID to TaskInfo
	TaskStatus      map[string]TaskStatus   // Map of task ID to TaskStatus
	Metrics         map[string]*TaskMetrics // Map of task ID to TaskMetrics
	WALFiles        map[string]*os.File     // Map of task ID to WAL file handle (for exactly-once)
	CheckpointPaths map[string]string       // Map of task ID to checkpoint file path
	StateDirs       map[string]string       // Map of task ID to state directory path
	LeaderConn      interface{}             // gRPC client connection to leader (will be *grpc.ClientConn later)
	server          *Server                 // Reference to the server
	currentJobSpec  *JobSpec                // Current job spec (set during InitializeTasks)
	sourceDir       string                  // Source directory for source tasks
	inputRate       int                     // Input rate (tuples per second)
	mu              sync.RWMutex            // Mutex for thread-safe access
}

// NewNodeManager creates a new node manager instance
// Sets NodeID to address:port+2000 (where address:port is the node address passed in)
func NewNodeManager(nodeAddr string, server *Server) *NodeManager {
	// Calculate NodeID as address:port+2000 from the node address
	calculatedNodeID := nodeAddr
	host, portStr, err := net.SplitHostPort(nodeAddr)
	if err == nil {
		if port, err := strconv.Atoi(portStr); err == nil {
			calculatedNodeID = fmt.Sprintf("%s:%d", host, port+2000)
		}
	}

	return &NodeManager{
		NodeID:          calculatedNodeID,
		TaskInfos:       make(map[string]*TaskInfo),
		TaskStatus:      make(map[string]TaskStatus),
		Metrics:         make(map[string]*TaskMetrics),
		WALFiles:        make(map[string]*os.File),
		CheckpointPaths: make(map[string]string),
		StateDirs:       make(map[string]string),
		LeaderConn:      nil,
		server:          server,
	}
}

// InitializeTasks initializes tasks on this node based on topology and assignments (RPC entry point)
func (nm *NodeManager) InitializeTasks(topology *Topology, assignments map[string]string, jobSpec *JobSpec, sourceDir string, inputRate int) error {
	nm.mu.Lock()
	defer nm.mu.Unlock()

	LogInfo(true, "NodeManager: Initializing tasks from topology on node %s", nm.NodeID)

	// Store JobSpec and source info for use in initializeTask and StartStreaming
	nm.currentJobSpec = jobSpec
	nm.sourceDir = sourceDir
	nm.inputRate = inputRate

	// Find all tasks whose address matches this node's NodeID (address:port+2000)
	for taskID, task := range topology.Tasks {
		// Check if task's address matches this node's NodeID
		if task.Address == nm.NodeID {
			// Initialize this task (create directories, WAL, checkpoint, start process)
			// Full task context is saved to config file, not stored in NodeManager
			taskInfo, err := nm.initializeTask(task, sourceDir, inputRate)
			if err != nil {
				return fmt.Errorf("failed to initialize task %s: %w", taskID, err)
			}

			nm.TaskInfos[taskID] = taskInfo
			nm.TaskStatus[taskID] = TaskRunning
			LogInfo(true, "NodeManager: Initialized task %s (stage: %d, PID: %d, Address: %s)", taskID, task.Stage, taskInfo.PID, task.Address)
		}
	}

	return nil
}

// initializeTask performs per-task initialization:
// 1. Get StageOp for the task's stage (skip for stage 0, which is source)
// 2. Start command process (executable from StageOp) - only for processing stages
// Returns TaskInfo with task reference and process info
func (nm *NodeManager) initializeTask(task *Task, sourceDir string, inputRate int) (*TaskInfo, error) {
	// Stage 0 is the source stage - it doesn't need a command process
	// It will read from source directory when StartStreaming is called
	if task.Stage == 0 {
		// Create TaskInfo without a process for source tasks
		taskInfo := &TaskInfo{
			TaskID:  task.TaskID,
			Task:    task,
			PID:     0, // No process for source tasks
			Process: nil,
			TaskDir: "",
			Stdin:   nil, // Source tasks don't read from stdin
			Stdout:  nil, // Source tasks write directly to downstream
		}
		LogInfo(true, "NodeManager: Task %s is a source task (stage 0) - will read from source directory", task.TaskID)
		return taskInfo, nil
	}

	// For processing stages (1, 2, ..., NStages), get StageOp
	// StageOps[0] maps to stage 1, StageOps[1] maps to stage 2, etc.
	var stageOp *StageOp
	if nm.currentJobSpec != nil {
		stageOpIndex := task.Stage - 1 // Map stage 1 -> StageOps[0], stage 2 -> StageOps[1], etc.
		if stageOpIndex >= 0 && stageOpIndex < len(nm.currentJobSpec.StageOps) {
			stageOp = &nm.currentJobSpec.StageOps[stageOpIndex]
		}
	}

	if stageOp == nil {
		return nil, fmt.Errorf("failed to get StageOp for task %s (stage %d) - JobSpec may not be set or stage out of bounds", task.TaskID, task.Stage)
	}

	// Start command process (executable from StageOp)
	process, pid, stdinPipe, stdoutPipe, err := nm.startCommandProcess(task, stageOp, sourceDir, inputRate)
	if err != nil {
		return nil, fmt.Errorf("failed to start command process for task %s: %w", task.TaskID, err)
	}

	// Create TaskInfo with task reference and process info
	taskInfo := &TaskInfo{
		TaskID:  task.TaskID,
		Task:    task,
		PID:     pid,
		Process: process,
		TaskDir: "", // Not needed for now
		Stdin:   stdinPipe,
		Stdout:  stdoutPipe,
	}

	// Start goroutine to read stdout and forward tuples (only for processing stages)
	// Source tasks (stage 0) don't have a process, they read from files directly
	if task.Stage > 0 {
		go nm.readTaskOutput(task, taskInfo)
	}

	LogInfo(true, "NodeManager: Task %s command process started PID=%d (exe: %s)", task.TaskID, pid, stageOp.Exe)

	return taskInfo, nil
}

// startCommandProcess creates a separate process to run the task's executable command
// The command reads tuples from stdin and writes output tuples to stdout
// Returns process, PID, stdin pipe writer, and stdout pipe reader
func (nm *NodeManager) startCommandProcess(task *Task, stageOp *StageOp, sourceDir string, inputRate int) (*os.Process, int, io.WriteCloser, io.ReadCloser, error) {
	taskDir := nm.getTaskDirectory(task.TaskID)

	// Convert to absolute path to avoid issues with relative paths in child process
	absTaskDir, err := filepath.Abs(taskDir)
	if err != nil {
		return nil, 0, nil, nil, fmt.Errorf("failed to get absolute path for task directory: %w", err)
	}

	// Create the task directory if it doesn't exist
	if err := os.MkdirAll(absTaskDir, 0755); err != nil {
		return nil, 0, nil, nil, fmt.Errorf("failed to create task directory %s: %w", absTaskDir, err)
	}

	// Convert executable path to absolute path
	// This is necessary because cmd.Dir changes the working directory to the task directory
	absExePath := stageOp.Exe
	if !filepath.IsAbs(stageOp.Exe) {
		// Resolve relative path to absolute path (relative to current working directory)
		absExe, err := filepath.Abs(stageOp.Exe)
		if err != nil {
			return nil, 0, nil, nil, fmt.Errorf("failed to resolve executable path %s: %w", stageOp.Exe, err)
		}
		absExePath = absExe
	}

	// Verify the executable exists
	if _, err := os.Stat(absExePath); os.IsNotExist(err) {
		return nil, 0, nil, nil, fmt.Errorf("executable not found: %s", absExePath)
	}

	// Build command to run the executable
	// The executable will read tuples from stdin and write to stdout
	cmd := exec.Command(absExePath, stageOp.Args...)

	// Create stdin pipe so we can write tuples to the process
	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		return nil, 0, nil, nil, fmt.Errorf("failed to create stdin pipe: %w", err)
	}

	// Create stdout pipe so we can read tuples from the process
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		stdinPipe.Close()
		return nil, 0, nil, nil, fmt.Errorf("failed to create stdout pipe: %w", err)
	}

	// Set up process attributes
	cmd.Dir = absTaskDir
	cmd.Stderr = os.Stderr // TODO: Redirect to task log file
	// cmd.Stdin and cmd.Stdout are set via pipes above

	// Start the process
	err = cmd.Start()
	if err != nil {
		stdinPipe.Close()
		stdoutPipe.Close()
		return nil, 0, nil, nil, fmt.Errorf("failed to start command process: %w", err)
	}

	process := cmd.Process
	pid := process.Pid

	LogInfo(true, "NodeManager: Started command process for task %s with PID=%d (exe: %s)", task.TaskID, pid, stageOp.Exe)

	return process, pid, stdinPipe, stdoutPipe, nil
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

	// Extract port from address for TaskConfig
	_, portStr, err := net.SplitHostPort(task.Address)
	port := 0
	if err == nil {
		if p, err := strconv.Atoi(portStr); err == nil {
			port = p
		}
	}

	config := TaskConfig{
		TaskID:        task.TaskID,
		Stage:         task.Stage,
		NodeID:        task.NodeID,
		Port:          port,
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

// readTaskOutput reads stdout from the task process, parses tuples, and forwards them to downstream tasks
// Only called for processing stages (stage > 0), not for source tasks (stage 0)
func (nm *NodeManager) readTaskOutput(task *Task, taskInfo *TaskInfo) {
	if taskInfo.Stdout == nil {
		LogError(true, "NodeManager: Stdout pipe not available for task %s", task.TaskID)
		return
	}

	scanner := bufio.NewScanner(taskInfo.Stdout)
	lineNum := 0

	LogInfo(true, "NodeManager: Started reading output from task %s (PID=%d)", task.TaskID, taskInfo.PID)

	for scanner.Scan() {
		line := scanner.Text()
		lineNum++

		// Skip empty lines
		if len(line) == 0 {
			continue
		}

		// Parse JSON tuple from the line
		var tuple Tuple
		if err := json.Unmarshal([]byte(line), &tuple); err != nil {
			LogError(true, "NodeManager: Task %s: Failed to parse tuple from line %d: %v (line: %s)", task.TaskID, lineNum, err, line)
			continue
		}

		// Set sender ID to this task
		tuple.SenderID = task.TaskID

		// Forward tuple to all downstream tasks
		nm.forwardTupleToDownstream(task, &tuple)
	}

	// Check for scanner errors
	if err := scanner.Err(); err != nil {
		LogError(true, "NodeManager: Task %s: Error reading stdout: %v", task.TaskID, err)
	} else {
		LogInfo(true, "NodeManager: Task %s: Stdout pipe closed (process may have exited)", task.TaskID)
	}
}

// forwardTupleToDownstream forwards a tuple to all downstream tasks using SendTuple
// If this is the final stage, it writes the tuple to the output file instead
func (nm *NodeManager) forwardTupleToDownstream(task *Task, tuple *Tuple) {
	// Check if this is the final stage (last processing stage)
	// Stages are: 0 (source), 1, 2, ..., NStages (processing stages)
	// Final stage = NStages
	if nm.currentJobSpec != nil && task.Stage == nm.currentJobSpec.NStages {
		// This is the final stage - write to output file
		nm.writeTupleToOutputFile(tuple)
		return
	}

	if len(task.OutputTargets) == 0 {
		// No downstream tasks - this might be a sink task
		LogInfo(true, "NodeManager: Task %s: No downstream tasks for tuple ID=%s", task.TaskID, tuple.ID)
		return
	}

	// Forward to each downstream task
	for downstreamTaskID, downstreamAddr := range task.OutputTargets {
		// Create a copy of the tuple for this downstream task
		// Set the target task ID for routing
		forwardTuple := Tuple{
			ID:        tuple.ID,
			Key:       tuple.Key,
			Value:     tuple.Value,
			Timestamp: tuple.Timestamp,
			BatchID:   tuple.BatchID,
			SenderID:  tuple.SenderID,
			TaskID:    downstreamTaskID, // Set target task ID for routing
		}

		// Send tuple to downstream task via Rainstorm TCP RPC
		_, err := SendTuple(downstreamAddr, &forwardTuple)
		if err != nil {
			LogError(true, "NodeManager: Task %s: Failed to forward tuple ID=%s to downstream task %s at %s: %v",
				task.TaskID, tuple.ID, downstreamTaskID, downstreamAddr, err)
			continue
		}

		LogInfo(true, "NodeManager: Task %s: Forwarded tuple ID=%s to downstream task %s at %s",
			task.TaskID, tuple.ID, downstreamTaskID, downstreamAddr)
	}
}

// writeTupleToOutputFile writes a tuple to the output file
// Multiple tasks in the final stage may write to the same file, so we use append mode
func (nm *NodeManager) writeTupleToOutputFile(tuple *Tuple) {
	if nm.currentJobSpec == nil || nm.currentJobSpec.DestFile == "" {
		LogError(true, "NodeManager: Cannot write tuple - DestFile not set in JobSpec")
		return
	}

	outputFile := nm.currentJobSpec.DestFile

	// Ensure output file path is absolute
	if !filepath.IsAbs(outputFile) {
		absPath, err := filepath.Abs(outputFile)
		if err != nil {
			LogError(true, "NodeManager: Failed to convert DestFile to absolute path: %v", err)
			// Try to use it as-is
		} else {
			outputFile = absPath
		}
	}

	// Open file in append mode (create if doesn't exist)
	file, err := os.OpenFile(outputFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		LogError(true, "NodeManager: Failed to open output file %s: %v", outputFile, err)
		return
	}
	defer file.Close()

	// Write tuple as JSON line (one tuple per line)
	tupleJSON, err := json.Marshal(tuple)
	if err != nil {
		LogError(true, "NodeManager: Failed to marshal tuple for output file: %v", err)
		return
	}

	// Write tuple JSON followed by newline
	if _, err := file.WriteString(string(tupleJSON) + "\n"); err != nil {
		LogError(true, "NodeManager: Failed to write tuple to output file %s: %v", outputFile, err)
		return
	}

	LogInfo(true, "NodeManager: Wrote tuple ID=%s to output file %s", tuple.ID, outputFile)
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
// For source tasks (stage 0), it starts reading from source directory and sending tuples
func (nm *NodeManager) StartStreaming() error {
	nm.mu.Lock()
	defer nm.mu.Unlock()

	LogInfo(true, "NodeManager: Starting streaming for %d tasks", len(nm.TaskInfos))

	for taskID, taskInfo := range nm.TaskInfos {
		status := nm.TaskStatus[taskID]
		if status != TaskRunning {
			return fmt.Errorf("task %s is not ready (status: %d)", taskID, status)
		}

		task := taskInfo.Task
		if task == nil {
			return fmt.Errorf("task %s has nil Task reference", taskID)
		}

		// If this is a source task (stage 0), start reading from source directory
		if task.Stage == 0 {
			LogInfo(true, "NodeManager: Starting source task %s (stage 0) - reading from %s", taskID, nm.sourceDir)
			// Start source task in a goroutine
			go nm.startSourceTask(task, taskInfo)
		}

		// Task process is already running (started in initializeTask)
		// The separate process will handle tuple processing for non-source tasks
		LogInfo(true, "NodeManager: Task %s (PID: %d, Stage: %d) is now running", taskID, taskInfo.PID, task.Stage)
	}

	return nil
}

// startSourceTask starts emitting tuples for a source task (stage 0)
// It reads from the source directory and sends tuples to downstream tasks
func (nm *NodeManager) startSourceTask(task *Task, taskInfo *TaskInfo) {
	LogInfo(true, "NodeManager: Starting source task %s - reading from %s", task.TaskID, nm.sourceDir)

	if nm.sourceDir == "" {
		LogError(true, "NodeManager: SourceDir is empty for task %s, cannot read files", task.TaskID)
		return
	}

	// Ensure SourceDir is an absolute path
	sourceDir := nm.sourceDir
	if !filepath.IsAbs(sourceDir) {
		absPath, err := filepath.Abs(sourceDir)
		if err != nil {
			LogError(true, "NodeManager: Task %s: Failed to convert SourceDir to absolute path: %v", task.TaskID, err)
			// Try to use it as-is
		} else {
			sourceDir = absPath
			LogInfo(true, "NodeManager: Task %s: Converted SourceDir to absolute path: %s", task.TaskID, sourceDir)
		}
	}

	// Check if source directory exists
	fileInfo, err := os.Stat(sourceDir)
	if err != nil {
		LogError(true, "NodeManager: Task %s: SourceDir does not exist: %s, error: %v", task.TaskID, sourceDir, err)
		return
	}

	// Calculate rate limiting delay if InputRate is specified
	var delay time.Duration
	if nm.inputRate > 0 {
		delay = time.Second / time.Duration(nm.inputRate)
	}

	// If it's a file, read it directly; if it's a directory, read all files in it
	if !fileInfo.IsDir() {
		// It's a single file, read it directly
		LogInfo(true, "NodeManager: Task %s: SourceDir is a file, reading directly: %s", task.TaskID, sourceDir)
		fileName := filepath.Base(sourceDir)
		nm.readFileAndEmitTuples(task, sourceDir, fileName, delay)
		return
	}

	// Read all files from source directory
	files, err := os.ReadDir(sourceDir)
	if err != nil {
		LogError(true, "NodeManager: Task %s: Failed to read source directory %s: %v", task.TaskID, sourceDir, err)
		return
	}

	// Process each file
	for _, file := range files {
		if file.IsDir() {
			continue
		}

		filePath := filepath.Join(sourceDir, file.Name())
		nm.readFileAndEmitTuples(task, filePath, file.Name(), delay)
	}

	LogInfo(true, "NodeManager: Task %s: Finished reading all files from source directory", task.TaskID)
}

// readFileAndEmitTuples reads a file and emits tuples for each line
func (nm *NodeManager) readFileAndEmitTuples(task *Task, filePath string, fileName string, delay time.Duration) {
	file, err := os.Open(filePath)
	if err != nil {
		LogError(true, "NodeManager: Task %s: Failed to open file %s: %v", task.TaskID, filePath, err)
		return
	}
	defer file.Close()

	// Read file line by line
	scanner := bufio.NewScanner(file)
	lineNumber := 0

	for scanner.Scan() {
		line := scanner.Text()
		lineNumber++

		// Create tuple with format: key = "filename:linenumber", value = line
		tuple := &Tuple{
			ID:        fmt.Sprintf("%s-%s-%d", task.TaskID, fileName, lineNumber),
			Key:       fmt.Sprintf("%s:%d", fileName, lineNumber),
			Value:     line,
			Timestamp: time.Now(),
			BatchID:   fileName, // Use filename as batch ID
			SenderID:  task.TaskID,
		}

		// Forward tuple to downstream tasks
		nm.forwardTupleToDownstream(task, tuple)

		// Rate limiting: sleep if InputRate is specified
		if delay > 0 {
			time.Sleep(delay)
		}
	}

	if err := scanner.Err(); err != nil {
		LogError(true, "NodeManager: Task %s: Error reading file %s: %v", task.TaskID, filePath, err)
		return
	}

	LogInfo(true, "NodeManager: Task %s: Read %d lines from file %s", task.TaskID, lineNumber, fileName)
}
