package main

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

// StageOp represents an operation for a stage
type StageOp struct {
	Exe  string   // Path to executable
	Args []string // Arguments for the executable
}

// JobSpec represents a job specification with stages and operations
type JobSpec struct {
	NStages       int       // Number of stages
	TasksPerStage int       // Number of tasks per stage
	StageOps      []StageOp // One operation per stage
	SourceDir     string    // HyDFS source directory
	DestFile      string    // HyDFS output file
	SourceAddress string    // Leader address (source of data streaming)
	ExactlyOnce   bool      // Enable exactly-once semantics
	Autoscale     bool      // Enable autoscaling
	InputRate     int       // Tuples per second
	LW            int       // Lower watermark / batch size
	HW            int       // Higher watermark / batch size
}

// Topology represents the complete streaming topology
type Topology struct {
	JobID  string           // Unique job identifier
	Tasks  map[string]*Task // Map of task ID to Task
	Stages []int            // List of stage numbers in order
	mu     sync.RWMutex     // Mutex for thread-safe access
}

// NewTopology creates a new topology instance
func NewTopology(jobID string) *Topology {
	return &Topology{
		JobID:  jobID,
		Tasks:  make(map[string]*Task),
		Stages: make([]int, 0),
	}
}

// AddTask adds a task to the topology
func (t *Topology) AddTask(task *Task) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Tasks[task.TaskID] = task
}

// GetTask returns a task by ID
func (t *Topology) GetTask(taskID string) (*Task, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	task, exists := t.Tasks[taskID]
	return task, exists
}

// Leader manages job submission, task placement, and coordination
type Leader struct {
	Topology        *Topology               // Current topology (single job at a time)
	Nodes           map[string]*NodeManager // Map of node address to NodeManager
	JobSpec         *JobSpec                // Current job specification
	AutoscaleTicker *time.Ticker            // Ticker for autoscaling checks
	Metrics         map[string]*TaskMetrics // Map of task ID to TaskMetrics
	Assignments     map[string]string       // Map of task ID to node address
	server          *Server                 // Reference to the server
	mu              sync.RWMutex            // Mutex for thread-safe access
}

// NewLeader creates a new leader instance
func NewLeader(server *Server) *Leader {
	return &Leader{
		Topology:    nil,
		Nodes:       make(map[string]*NodeManager),
		JobSpec:     nil,
		Metrics:     make(map[string]*TaskMetrics),
		Assignments: make(map[string]string),
		server:      server,
	}
}

// SubmitJob handles job submission
func (l *Leader) SubmitJob(job *JobSpec) error {
	l.mu.Lock()
	l.JobSpec = job
	l.mu.Unlock()

	LogInfo(true, "Leader: Submitting job with %d stages, %d tasks per stage", job.NStages, job.TasksPerStage)

	// Step 1: Create topology from job spec
	topology, err := l.CreateTopology(job)
	if err != nil {
		return fmt.Errorf("failed to create topology: %w", err)
	}

	l.mu.Lock()
	l.Topology = topology
	l.mu.Unlock()

	LogInfo(true, "Leader: Created topology with %d tasks", len(topology.Tasks))

	// Step 2: Compute task assignments (assign tasks to nodes)
	assignments, err := l.computeTaskAssignments(topology)
	if err != nil {
		return fmt.Errorf("failed to compute task assignments: %w", err)
	}

	l.mu.Lock()
	l.Assignments = assignments
	l.mu.Unlock()

	LogInfo(true, "Leader: Computed task assignments for %d tasks", len(assignments))

	// Step 3: Initialize all tasks and update topology
	err = l.InitializeTasks()
	if err != nil {
		return fmt.Errorf("failed to send topology to nodes: %w", err)
	}

	LogInfo(true, "Leader: All nodes initialized tasks successfully")

	// Step 4: Start streaming after all nodes are ready
	err = l.StartStreaming()
	if err != nil {
		return fmt.Errorf("failed to start streaming: %w", err)
	}

	LogInfo(true, "Leader: Job submission completed successfully")
	return nil
}

// CreateTopology creates a topology from job specification using server members
func (l *Leader) CreateTopology(job *JobSpec) (*Topology, error) {
	if l.server == nil || l.server.Members == nil {
		return nil, fmt.Errorf("server or members not available")
	}

	// Generate a unique job ID
	jobID := fmt.Sprintf("job-%d", time.Now().Unix())
	topology := NewTopology(jobID)

	// Get all alive members (excluding self)
	aliveMembers := l.server.Members.GetAliveMembers(l.server.Addr)
	if len(aliveMembers) == 0 {
		return nil, fmt.Errorf("no alive members available")
	}

	LogInfo(true, "Leader: Creating topology with %d alive members", len(aliveMembers))

	// Get timestamp for unique task IDs
	timestamp := time.Now().Unix()

	// Create tasks for processing stages (stages 1 to NStages)
	// Stages 1 to NStages are processing stages (use StageOps)
	taskIDCounter := 0
	totalStages := job.NStages // Only processing stages (no stage 0)

	for stage := 1; stage <= totalStages; stage++ {
		topology.Stages = append(topology.Stages, stage)

		// Create TasksPerStage tasks for this stage
		for taskIdx := 0; taskIdx < job.TasksPerStage; taskIdx++ {
			taskID := fmt.Sprintf("task-%d-%d-%d", stage, taskIdx, timestamp)
			taskIDCounter++

			// Create task
			task := NewTask(taskID, stage)

			// Set task properties from job spec
			task.ExactlyOnce = job.ExactlyOnce
			task.AutoscaleMode = job.Autoscale

			// Set up input/output connections
			// Stage 1 tasks receive data from leader (SourceAddress)
			// Stages 2+ connect to previous stage tasks
			if stage == 1 {
				// Stage 1 tasks receive data from leader (SourceAddress)
				// Use a special key "leader" to identify the source
				if job.SourceAddress != "" {
					task.AddInputTask("leader", job.SourceAddress)
					LogInfo(true, "Leader: Set stage 1 task %s InputTask from leader at %s", taskID, job.SourceAddress)
				}
			} else if stage > 1 {
				// Connect to all tasks in previous stage (InputTasks)
				// Will be filled in with actual node:port after assignments are computed
				for prevTaskIdx := 0; prevTaskIdx < job.TasksPerStage; prevTaskIdx++ {
					prevTaskID := fmt.Sprintf("task-%d-%d-%d", stage-1, prevTaskIdx, timestamp)
					task.AddInputTask(prevTaskID, "") // Empty for now, filled in Pass 2
				}
			}

			// Set up OutputTargets for downstream tasks
			if stage < totalStages {
				// Connect to all tasks in next stage
				for nextTaskIdx := 0; nextTaskIdx < job.TasksPerStage; nextTaskIdx++ {
					nextTaskID := fmt.Sprintf("task-%d-%d-%d", stage+1, nextTaskIdx, timestamp)
					// Will be filled in with actual node:port after assignments are computed
					task.AddOutputTarget(nextTaskID, "")
				}
			}

			// Add task to topology
			topology.AddTask(task)
		}
	}

	LogInfo(true, "Leader: Created topology with %d tasks across %d processing stages (stages 1-%d). Leader will stream data directly to stage 1 tasks.", len(topology.Tasks), totalStages, job.NStages)
	return topology, nil
}

// UpdateTopology updates the topology when tasks are added/removed
func (l *Leader) UpdateTopology() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	LogInfo(true, "Leader: Updating topology")

	// TODO: Rebuild topology based on current state
	// TODO: This is called during autoscaling or node failures
	// TODO: Notify all NodeManagers to update routing

	return nil
}

// HandleTaskFailure handles task failure and triggers recovery
func (l *Leader) HandleTaskFailure(taskID string) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	LogInfo(true, "Leader: Handling failure of task %s", taskID)

	// TODO: Mark task as failed
	// TODO: Reassign
	// TODO: Update topology
	// TODO: Notify NodeManagers

	return nil
}

// Autoscale performs autoscaling based on metrics
func (l *Leader) Autoscale() error {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if l.JobSpec == nil || !l.JobSpec.Autoscale {
		return nil // Autoscaling not enabled
	}

	LogInfo(true, "Leader: Running autoscaling check")

	// TODO: Collect metrics from all nodes
	// TODO: Analyze metrics (throughput, latency, etc.)
	// TODO: Decide to scale up or down
	// TODO: Add/remove tasks from stages
	// TODO: Call UpdateTopology()

	return nil
}

// InitializeTasks sends the full topology and assignments to all nodes to initialize tasks
// Returns error if any node fails to initialize tasks (readiness check is implicit in response)
// Assumes assignments have already been computed and stored in l.Assignments
func (l *Leader) InitializeTasks() error {
	l.mu.RLock()
	topology := l.Topology
	assignments := l.Assignments
	l.mu.RUnlock()

	if topology == nil {
		return fmt.Errorf("no topology to send")
	}

	if assignments == nil || len(assignments) == 0 {
		return fmt.Errorf("no task assignments available")
	}

	LogInfo(true, "Leader: Sending topology to nodes (readiness acknowledged via InitializeTasks response)")

	// Step 1: Get all unique nodes that have tasks assigned
	nodeSet := make(map[string]bool)
	for _, nodeAddr := range assignments {
		nodeSet[nodeAddr] = true
	}

	LogInfo(true, "Leader: Sending topology to %d nodes", len(nodeSet))

	// Step 2: Send topology to each node and collect responses
	var errors []error
	// Get SourceDir and InputRate from JobSpec
	sourceDir := ""
	inputRate := 0
	if l.JobSpec != nil {
		sourceDir = l.JobSpec.SourceDir
		inputRate = l.JobSpec.InputRate
	}

	for nodeAddr := range nodeSet {
		resp, err := CallInitializeTasks(nodeAddr, topology.JobID, topology, assignments, l.JobSpec, sourceDir, inputRate, l.server)
		if err != nil {
			LogError(true, "Leader: Failed to send topology to node %s: %v", nodeAddr, err)
			errors = append(errors, fmt.Errorf("node %s: %w", nodeAddr, err))
			continue
		}

		if !resp.Success {
			LogError(true, "Leader: Node %s failed to initialize tasks: %s", nodeAddr, resp.Message)
			errors = append(errors, fmt.Errorf("node %s: %s", nodeAddr, resp.Message))
			continue
		}

		LogInfo(true, "Leader: Node %s initialized tasks successfully", nodeAddr)
	}

	if len(errors) > 0 {
		return fmt.Errorf("failed to initialize tasks on %d nodes: %v", len(errors), errors)
	}
	// TODO: Handle failures

	LogInfo(true, "Leader: All nodes initialized tasks successfully")
	return nil
}

// AddTaskToNode adds a new task to a specific node via RPC
// This is used for dynamic task addition (e.g., autoscaling)
func (l *Leader) AddTaskToNode(task *Task, nodeAddress string) error {
	l.mu.RLock()
	jobSpec := l.JobSpec
	l.mu.RUnlock()

	if jobSpec == nil {
		return fmt.Errorf("no job spec available")
	}

	if task == nil {
		return fmt.Errorf("task is nil")
	}

	LogInfo(true, "Leader: Adding task %s to node %s", task.TaskID, nodeAddress)

	// Call AddTask RPC on the target node
	resp, err := CallAddTask(nodeAddress, task, jobSpec, l.server)
	if err != nil {
		return fmt.Errorf("failed to add task %s to node %s: %w", task.TaskID, nodeAddress, err)
	}

	if !resp.Success {
		return fmt.Errorf("node %s failed to add task %s: %s", nodeAddress, task.TaskID, resp.Message)
	}

	LogInfo(true, "Leader: Successfully added task %s to node %s", task.TaskID, nodeAddress)
	return nil
}

// SendTopologyUpdate sends topology updates to all nodes
// This updates existing tasks' InputTasks and OutputTargets on nodes
func (l *Leader) SendTopologyUpdate() error {
	l.mu.RLock()
	topology := l.Topology
	assignments := l.Assignments
	l.mu.RUnlock()

	if topology == nil {
		return fmt.Errorf("no topology to send")
	}

	LogInfo(true, "Leader: Sending topology update to nodes for job %s", topology.JobID)

	// Get all unique nodes that have tasks assigned
	nodeSet := make(map[string]bool)
	for _, nodeAddr := range assignments {
		nodeSet[nodeAddr] = true
	}

	LogInfo(true, "Leader: Sending topology update to %d nodes", len(nodeSet))

	// Send topology update to each node
	var errors []error
	for nodeAddr := range nodeSet {
		resp, err := CallUpdateTopology(nodeAddr, topology, l.server)
		if err != nil {
			LogError(true, "Leader: Failed to send topology update to node %s: %v", nodeAddr, err)
			errors = append(errors, fmt.Errorf("node %s: %w", nodeAddr, err))
			continue
		}

		if !resp.Success {
			LogError(true, "Leader: Node %s failed to update topology: %s", nodeAddr, resp.Message)
			errors = append(errors, fmt.Errorf("node %s: %s", nodeAddr, resp.Message))
			continue
		}

		LogInfo(true, "Leader: Node %s successfully updated topology", nodeAddr)
	}

	if len(errors) > 0 {
		return fmt.Errorf("failed to update topology on %d nodes: %v", len(errors), errors)
	}

	LogInfo(true, "Leader: All nodes successfully updated topology")
	return nil
}

// KillTaskOnNode kills a task process on a specific node
// This is used for task removal or scaling down
func (l *Leader) KillTaskOnNode(taskID string, nodeAddress string) error {
	if taskID == "" {
		return fmt.Errorf("taskID is empty")
	}

	if nodeAddress == "" {
		return fmt.Errorf("nodeAddress is empty")
	}

	LogInfo(true, "Leader: Killing task %s on node %s", taskID, nodeAddress)

	// Call KillTask RPC on the target node
	resp, err := CallKillTask(nodeAddress, taskID, l.server)
	if err != nil {
		return fmt.Errorf("failed to kill task %s on node %s: %w", taskID, nodeAddress, err)
	}

	if !resp.Success {
		return fmt.Errorf("node %s failed to kill task %s: %s", nodeAddress, taskID, resp.Message)
	}

	LogInfo(true, "Leader: Successfully killed task %s on node %s", taskID, nodeAddress)
	return nil
}

// UpdateMetrics updates metrics and task status from a node's report
func (l *Leader) UpdateMetrics(report *NodeMetricsReport) {
	l.mu.Lock()
	defer l.mu.Unlock()

	// Update task metrics
	for _, metrics := range report.TaskMetrics {
		l.Metrics[metrics.TaskID] = metrics
	}

	// Note: We don't store task status in leader currently, but we could if needed
	// For now, we just log the status updates
	for _, statusReport := range report.TaskStatus {
		LogInfo(false, "Leader: Task %s status: %d (from node %s)", statusReport.TaskID, statusReport.Status, report.NodeID)
	}

	LogInfo(false, "Leader: Updated metrics for %d tasks from node %s", len(report.TaskMetrics), report.NodeID)
}

// computeTaskAssignments computes which tasks should run on which nodes (round-robin)
func (l *Leader) computeTaskAssignments(topology *Topology) (map[string]string, error) {
	if l.server == nil || l.server.Members == nil {
		return nil, fmt.Errorf("server or members not available")
	}

	// Get all alive members (excluding self)
	aliveMembers := l.server.Members.GetAliveMembers(l.server.Addr)
	if len(aliveMembers) == 0 {
		return nil, fmt.Errorf("no alive members available")
	}

	assignments := make(map[string]string)
	nodeIndex := 0

	// Assign each task to a node in round-robin fashion
	for taskID := range topology.Tasks {
		nodeAddr := aliveMembers[nodeIndex%len(aliveMembers)].Address
		assignments[taskID] = nodeAddr
		nodeIndex++
		LogInfo(true, "Leader: Assigned task %s to node %s", taskID, nodeAddr)
	}

	// Pass 1: Set NodeID and Address for all tasks (all tasks on same node use node port + 2000)
	for taskID, task := range topology.Tasks {
		if nodeAddr, exists := assignments[taskID]; exists {
			task.NodeID = nodeAddr

			// Extract host and port from node address, add 2000 to port
			host, portStr, _ := net.SplitHostPort(nodeAddr)

			port, _ := strconv.Atoi(portStr)

			// Set address with port + 2000
			task.Address = fmt.Sprintf("%s:%d", host, port+2000)
			LogInfo(true, "Leader: Set task %s NodeID=%s, Address=%s", taskID, nodeAddr, task.Address)
		}
	}

	// Pass 2: Fill InputTasks and OutputTargets (now all Addresses are set)
	for taskID, task := range topology.Tasks {
		// Update InputTasks with actual addresses for upstream tasks (for ACKs)
		for upstreamTaskID := range task.InputTasks {
			if _, exists := assignments[upstreamTaskID]; exists {
				// Find the address for the upstream task (already set in Pass 1)
				if upstreamTask, exists := topology.Tasks[upstreamTaskID]; exists {
					task.InputTasks[upstreamTaskID] = upstreamTask.Address
					LogInfo(true, "Leader: Set InputTask for task %s <- %s at %s", taskID, upstreamTaskID, upstreamTask.Address)
				}
			}
		}

		// Update OutputTargets with actual addresses for downstream tasks
		for downstreamTaskID := range task.OutputTargets {
			if _, exists := assignments[downstreamTaskID]; exists {
				// Find the address for the downstream task (already set in Pass 1)
				if downstreamTask, exists := topology.Tasks[downstreamTaskID]; exists {
					task.OutputTargets[downstreamTaskID] = downstreamTask.Address
					LogInfo(true, "Leader: Set OutputTarget for task %s -> %s at %s", taskID, downstreamTaskID, downstreamTask.Address)
				}
			}
		}
	}

	return assignments, nil
}

// Leader starts streaming and acts as a source as well
func (l *Leader) StartStreaming() error {

	// Start source task to stream data to stage 1 tasks
	l.mu.RLock()
	topology := l.Topology
	job := l.JobSpec
	l.mu.RUnlock()

	if job != nil {
		go l.startSourceTask(job, topology)
	}

	return nil
}

// startSourceTask reads from source directory and streams tuples to stage 1 tasks
func (l *Leader) startSourceTask(job *JobSpec, topology *Topology) {
	LogInfo(true, "Leader: Starting source task - reading from %s", job.SourceDir)

	if job.SourceDir == "" {
		LogError(true, "Leader: SourceDir is empty, cannot read files")
		return
	}

	// Check if source directory exists (only once)
	fileInfo, err := os.Stat(job.SourceDir)
	if err != nil {
		LogError(true, "Leader: SourceDir does not exist: %s, error: %v", job.SourceDir, err)
		return
	}

	// Get all stage 1 tasks from topology
	stage1Tasks := make([]*Task, 0)
	for _, task := range topology.Tasks {
		if task.Stage == 1 {
			stage1Tasks = append(stage1Tasks, task)
		}
	}

	if len(stage1Tasks) == 0 {
		LogError(true, "Leader: No stage 1 tasks found in topology")
		return
	}

	LogInfo(true, "Leader: Found %d stage 1 tasks to stream to", len(stage1Tasks))

	// Calculate rate limiting delay if InputRate is specified
	var delay time.Duration
	if job.InputRate > 0 {
		delay = time.Second / time.Duration(job.InputRate)
	}

	// If it's a file, read it directly; if it's a directory, read all files in it
	if !fileInfo.IsDir() {
		// It's a single file, read it directly
		LogInfo(true, "Leader: SourceDir is a file, reading directly: %s", job.SourceDir)
		fileName := filepath.Base(job.SourceDir)
		l.readFileAndEmitTuples(job.SourceDir, fileName, delay, stage1Tasks)
		return
	}

	// Read all files from source directory
	files, err := os.ReadDir(job.SourceDir)
	if err != nil {
		LogError(true, "Leader: Failed to read source directory %s: %v", job.SourceDir, err)
		return
	}

	// Process each file
	for _, file := range files {
		if file.IsDir() {
			continue
		}

		filePath := filepath.Join(job.SourceDir, file.Name())
		l.readFileAndEmitTuples(filePath, file.Name(), delay, stage1Tasks)
	}

	LogInfo(true, "Leader: Finished reading all files from source directory")
}

// readFileAndEmitTuples reads a file and emits tuples for each line, routing to stage 1 tasks
func (l *Leader) readFileAndEmitTuples(filePath string, fileName string, delay time.Duration, stage1Tasks []*Task) {
	file, err := os.Open(filePath)
	if err != nil {
		LogError(true, "Leader: Failed to open file %s: %v", filePath, err)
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
		key := fmt.Sprintf("%s:%d", fileName, lineNumber)
		tuple := &Tuple{
			ID:        fmt.Sprintf("leader-%s-%d", fileName, lineNumber),
			Key:       key,
			Value:     line,
			Timestamp: time.Now(),
			BatchID:   fileName, // Use filename as batch ID
			SenderID:  "leader",
		}

		// Route tuple to stage 1 task based on key hashing
		selectedTask := selectTaskByKey(key, stage1Tasks)
		if selectedTask == nil {
			LogError(true, "Leader: Failed to select stage 1 task for tuple key=%s", key)
			continue
		}

		// Set target task ID
		tuple.TaskID = selectedTask.TaskID

		// Send tuple to selected stage 1 task
		_, err := SendTuple(selectedTask.Address, tuple)
		if err != nil {
			LogError(true, "Leader: Failed to send tuple ID=%s (key=%s) to stage 1 task %s at %s: %v",
				tuple.ID, key, selectedTask.TaskID, selectedTask.Address, err)
			continue
		}

		LogInfo(true, "Leader: Sent tuple ID=%s (key=%s) to stage 1 task %s at %s",
			tuple.ID, key, selectedTask.TaskID, selectedTask.Address)

		// Rate limiting: sleep if InputRate is specified
		if delay > 0 {
			time.Sleep(delay)
		}
	}

	if err := scanner.Err(); err != nil {
		LogError(true, "Leader: Error reading file %s: %v", filePath, err)
		return
	}

	LogInfo(true, "Leader: Read %d lines from file %s", lineNumber, fileName)
}
