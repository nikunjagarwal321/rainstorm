package main

import (
	"fmt"
	"net"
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
	ExactlyOnce   bool      // Enable exactly-once semantics
	Autoscale     bool      // Enable autoscaling
	InputRate     int       // Tuples per second
	LW            int       // Lower watermark / batch size
	HW            int       // Higher watermark / batch size
}

// TaskSpec represents a task specification for initialization
type TaskSpec struct {
	TaskID        string
	Stage         int
	ProcessFunc   ProcessFunc
	InputTasks    map[string]string // Upstream taskID -> "Node:Port"
	OutputTargets map[string]string
	ExactlyOnce   bool
	AutoscaleMode bool
	HydfsLogPath  string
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

	// Step 3: Send topology to all nodes
	err = l.SendTopologyToNodes()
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

	// Create tasks for each stage
	taskIDCounter := 0
	for stage := 0; stage < job.NStages; stage++ {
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
			if stage > 0 {
				// Connect to all tasks in previous stage (InputTasks)
				// Will be filled in with actual node:port after assignments are computed
				for prevTaskIdx := 0; prevTaskIdx < job.TasksPerStage; prevTaskIdx++ {
					prevTaskID := fmt.Sprintf("task-%d-%d-%d", stage-1, prevTaskIdx, timestamp)
					task.AddInputTask(prevTaskID, "") // Empty for now, filled in Pass 2
				}
			}

			// Set up OutputTargets for downstream tasks
			if stage < job.NStages-1 {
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

	LogInfo(true, "Leader: Created topology with %d tasks across %d stages", len(topology.Tasks), job.NStages)
	return topology, nil
}

// ScheduleTasks computes task placement and assigns tasks to nodes
func (l *Leader) ScheduleTasks() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.Topology == nil {
		return fmt.Errorf("no topology to schedule")
	}

	LogInfo(true, "Leader: Scheduling %d tasks", len(l.Topology.Tasks))

	// TODO: Get alive nodes
	// TODO: Compute task placement (round-robin or other strategy)
	// TODO: Assign tasks to nodes
	// TODO: Update NodeManagers

	return nil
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
	// TODO: Determine recovery strategy (restart, reassign, etc.)
	// TODO: Update topology
	// TODO: Notify affected NodeManagers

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

// SendTopologyToNodes sends the full topology and assignments to all nodes
// Returns error if any node fails to initialize tasks (readiness check is implicit in response)
// Assumes assignments have already been computed and stored in l.Assignments
func (l *Leader) SendTopologyToNodes() error {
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
		resp, err := CallInitializeTasks(nodeAddr, topology.JobID, topology, assignments, sourceDir, inputRate, l.server)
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

	// Pass 1: Set NodeID and Port for all tasks (per-node port counter)
	portBase := 7000                         // Base port for task communication
	nodePortCounters := make(map[string]int) // Per-node port counter

	// TODO: remove this logic
	portIndex := 0

	for taskID, task := range topology.Tasks {
		if nodeAddr, exists := assignments[taskID]; exists {
			// Initialize counter for this node if not exists
			if _, exists := nodePortCounters[nodeAddr]; !exists {
				nodePortCounters[nodeAddr] = 0
			}

			task.NodeID = nodeAddr
			// TODO : uncomment this
			// task.Port = portBase + nodePortCounters[nodeAddr]
			task.Port = portBase + portIndex
			portIndex++
			nodePortCounters[nodeAddr]++
			LogInfo(true, "Leader: Set task %s NodeID=%s, Port=%d", taskID, nodeAddr, task.Port)
		}
	}

	// Pass 2: Fill InputTasks and OutputTargets (now all Ports are set)
	for taskID, task := range topology.Tasks {
		// Update InputTasks with actual node:port addresses for upstream tasks (for ACKs)
		for upstreamTaskID := range task.InputTasks {
			if upstreamNodeAddr, exists := assignments[upstreamTaskID]; exists {
				// Find the port for the upstream task (already set in Pass 1)
				if upstreamTask, exists := topology.Tasks[upstreamTaskID]; exists {
					// Extract host/IP from node address (nodeAddr might be "host:port", we only need host)
					host, _, err := net.SplitHostPort(upstreamNodeAddr)
					if err != nil {
						// If SplitHostPort fails, assume the address is just a hostname/IP
						host = upstreamNodeAddr
					}
					nodePort := fmt.Sprintf("%s:%d", host, upstreamTask.Port)
					task.InputTasks[upstreamTaskID] = nodePort
					LogInfo(true, "Leader: Set InputTask for task %s <- %s at %s", taskID, upstreamTaskID, nodePort)
				}
			}
		}

		// Update OutputTargets with actual node:port addresses for downstream tasks
		for downstreamTaskID := range task.OutputTargets {
			if downstreamNodeAddr, exists := assignments[downstreamTaskID]; exists {
				// Find the port for the downstream task (already set in Pass 1)
				if downstreamTask, exists := topology.Tasks[downstreamTaskID]; exists {
					// Extract host/IP from node address (nodeAddr might be "host:port", we only need host)
					host, _, err := net.SplitHostPort(downstreamNodeAddr)
					if err != nil {
						// If SplitHostPort fails, assume the address is just a hostname/IP
						host = downstreamNodeAddr
					}
					nodePort := fmt.Sprintf("%s:%d", host, downstreamTask.Port)
					task.OutputTargets[downstreamTaskID] = nodePort
					LogInfo(true, "Leader: Set OutputTarget for task %s -> %s at %s", taskID, downstreamTaskID, nodePort)
				}
			}
		}
	}

	return assignments, nil
}

// StartStreaming issues START_STREAMING command to all nodes
func (l *Leader) StartStreaming() error {
	l.mu.RLock()
	topology := l.Topology
	assignments := l.Assignments
	l.mu.RUnlock()

	if topology == nil {
		return fmt.Errorf("no topology to start streaming")
	}

	LogInfo(true, "Leader: Issuing START_STREAMING to all nodes")

	// Get all unique nodes that have tasks assigned
	nodeSet := make(map[string]bool)
	for _, nodeAddr := range assignments {
		nodeSet[nodeAddr] = true
	}

	// Send START_STREAMING to each node
	var errors []error
	for nodeAddr := range nodeSet {
		resp, err := CallStartStreaming(nodeAddr, topology.JobID, l.server)
		if err != nil {
			LogError(true, "Leader: Failed to start streaming on node %s: %v", nodeAddr, err)
			errors = append(errors, fmt.Errorf("node %s: %w", nodeAddr, err))
			continue
		}

		if !resp.Success {
			LogError(true, "Leader: Node %s failed to start streaming: %s", nodeAddr, resp.Message)
			errors = append(errors, fmt.Errorf("node %s: %s", nodeAddr, resp.Message))
			continue
		}

		LogInfo(true, "Leader: Node %s started streaming successfully", nodeAddr)
	}

	if len(errors) > 0 {
		return fmt.Errorf("failed to start streaming on %d nodes: %v", len(errors), errors)
	}

	LogInfo(true, "Leader: All nodes started streaming successfully")
	return nil
}
