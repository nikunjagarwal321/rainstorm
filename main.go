package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Printf("Usage: %s <nodeName> or %s task-listener <taskConfigPath>\n", os.Args[0], os.Args[0])
		os.Exit(1)
	}

	// Check if this is a task-listener process
	if os.Args[1] == "task-listener" {
		if len(os.Args) < 3 {
			fmt.Printf("Usage: %s task-listener <taskConfigPath>\n", os.Args[0])
			os.Exit(1)
		}

		taskConfigPath := os.Args[2]

		// Load task config and run task listener process
		runTaskListener(taskConfigPath)
		return
	}

	// Normal server mode
	nodeName := os.Args[1]

	// Initialize logger first
	if err := InitializeLogger(nodeName); err != nil {
		fmt.Printf("Failed to initialize logger: %v\n", err)
		os.Exit(1)
	}

	ConsolePrintf("Current node name: %s\n", nodeName)
	nodeAddr := NodeMap[nodeName]
	ConsolePrintf("Current node address: %s\n", nodeAddr)
	var isIntroducer = false
	if nodeAddr == Config.IntroducerAddr {
		isIntroducer = true
	}

	s := NewServer(nodeAddr, Config.IntroducerAddr, isIntroducer)
	if err := s.Start(); err != nil {
		LogError(true, "Server error: %v", err)
	}
}

// runTaskListener runs a task listener process
func runTaskListener(taskConfigPath string) {
	// Load task configuration from file
	config, err := loadTaskConfig(taskConfigPath)
	if err != nil {
		fmt.Printf("Failed to load task config from %s: %v\n", taskConfigPath, err)
		os.Exit(1)
	}

	fmt.Printf("Task listener started: taskID=%s, port=%d, nodeID=%s, taskDir=%s\n",
		config.TaskID, config.Port, config.NodeID, config.TaskDir)
	fmt.Printf("InputTasks: %v\n", config.InputTasks)
	fmt.Printf("OutputTargets: %v\n", config.OutputTargets)
	fmt.Printf("ExactlyOnce: %v\n", config.ExactlyOnce)

	// Initialize task listener state
	taskListener := &TaskListener{
		Config:         config,
		InFlight:       make(map[string]*Tuple),
		Processed:      make(map[string]bool), // For duplicate detection
		OutputConns:    make(map[string]net.Conn),
		OutputEncoders: make(map[string]*json.Encoder),
		mu:             sync.RWMutex{},
	}

	// Initialize persistent connections to downstream tasks
	if err := taskListener.initializeOutputConnections(); err != nil {
		fmt.Printf("Task %s: Failed to initialize output connections: %v\n", config.TaskID, err)
		// Continue anyway - connections will be established on-demand
	}

	// Start listening on port
	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", config.Port))
	if err != nil {
		fmt.Printf("Failed to listen on port %d: %v\n", config.Port, err)
		os.Exit(1)
	}
	defer listener.Close()

	fmt.Printf("Task %s listening on port %d\n", config.TaskID, config.Port)

	// If this is a source task (stage 0), start emitting tuples
	if config.Stage == 0 {
		go taskListener.startSourceTask()
	}

	// Accept connections and handle tuples
	for {
		conn, err := listener.Accept()
		if err != nil {
			fmt.Printf("Failed to accept connection: %v\n", err)
			continue
		}

		// Handle each connection in a separate goroutine
		go taskListener.handleConnection(conn)
	}
}

// TaskListener manages the state for a task listener process
type TaskListener struct {
	Config         *TaskConfig
	InFlight       map[string]*Tuple        // Map of tuple ID to tuple (for exactly-once tracking)
	Processed      map[string]bool          // Set of processed tuple IDs (for duplicate detection)
	OutputConns    map[string]net.Conn      // Map of downstream taskID -> connection (persistent connections)
	OutputEncoders map[string]*json.Encoder // Map of downstream taskID -> encoder (for the connection)
	connMu         sync.RWMutex             // Mutex for thread-safe access to connections
	mu             sync.RWMutex             // Mutex for thread-safe access to other state
}

// handleConnection handles a single connection and processes incoming tuples
func (tl *TaskListener) handleConnection(conn net.Conn) {
	defer conn.Close()

	fmt.Printf("Task %s: Accepted connection from %s\n", tl.Config.TaskID, conn.RemoteAddr())

	decoder := json.NewDecoder(conn)
	for {
		var tuple Tuple
		if err := decoder.Decode(&tuple); err != nil {
			// Connection closed or error
			fmt.Printf("Task %s: Connection closed or error: %v\n", tl.Config.TaskID, err)
			return
		}

		// Process the received tuple
		tl.processTuple(&tuple)
	}
}

// processTuple processes a received tuple
func (tl *TaskListener) processTuple(tuple *Tuple) {
	tl.mu.Lock()
	defer tl.mu.Unlock()

	fmt.Printf("Task %s: Received tuple ID=%s from sender=%s\n", tl.Config.TaskID, tuple.ID, tuple.SenderID)

	// Step 1: Check for duplicates (if exactly-once)

	if tl.Processed[tuple.ID] {
		fmt.Printf("Task %s: Duplicate tuple detected: %s (already processed)\n", tl.Config.TaskID, tuple.ID)
		// Send ACK for duplicate (already processed)
		go tl.sendACK(tuple.SenderID, tuple.ID)
		return
	}

	// Step 2: Add to InFlight (for exactly-once tracking)
	if tl.Config.ExactlyOnce {
		tl.InFlight[tuple.ID] = tuple
	}

	// Step 3: Process tuple (placeholder - will be replaced with actual processing)
	outputTuples := tl.processTupleLogic(tuple)

	// Step 4: Mark as processed (if exactly-once)
	if tl.Config.ExactlyOnce {
		tl.Processed[tuple.ID] = true
		delete(tl.InFlight, tuple.ID)
	}

	// Step 5: Send ACK back to sender (if exactly-once)
	if tl.Config.ExactlyOnce {
		go tl.sendACK(tuple.SenderID, tuple.ID)
	}

	// Step 6: Forward output tuples to downstream tasks
	for _, outputTuple := range outputTuples {
		// Set sender ID to this task
		outputTuple.SenderID = tl.Config.TaskID
		go tl.forwardTuple(outputTuple)
	}
}

// processTupleLogic processes a tuple and returns output tuples
// TODO: Replace with actual processing logic based on StageOp
func (tl *TaskListener) processTupleLogic(tuple *Tuple) []*Tuple {
	// For now, just pass through the tuple (identity function)
	// In the future, this will execute the StageOp.Exe with StageOp.Args
	fmt.Printf("Task %s: Processing tuple ID=%s\n", tl.Config.TaskID, tuple.ID)

	// Create output tuple (pass through for now)
	outputTuple := &Tuple{
		ID:        fmt.Sprintf("tuple-%s-out", time.Now()),
		Key:       tuple.Key,
		Value:     tuple.Value,
		Timestamp: time.Now(),
		BatchID:   tuple.BatchID,
		SenderID:  tl.Config.TaskID,
	}
	fmt.Printf("Tuple Key : %s, Tuple Value : %s\n", tuple.Key, tuple.Value)

	return []*Tuple{outputTuple}
}

// sendACK sends an ACK back to the upstream task
func (tl *TaskListener) sendACK(senderTaskID string, tupleID string) {
	// Get the upstream task's address from InputTasks
	if tl.Config.Stage == 0 {
		LogInfo(true, "Task %s: Source Task. No ACK \n", tl.Config.TaskID)
		return
	}
	upstreamAddr, exists := tl.Config.InputTasks[senderTaskID]
	if !exists {
		LogInfo(true, "Task %s: Cannot send ACK - upstream task %s not found in InputTasks\n", tl.Config.TaskID, senderTaskID)
		return
	}

	// Create ACK message
	ack := map[string]string{
		"type":     "ACK",
		"tuple_id": tupleID,
		"task_id":  tl.Config.TaskID,
	}

	// Send ACK to upstream task
	conn, err := net.Dial("tcp", upstreamAddr)
	if err != nil {
		fmt.Printf("Task %s: Failed to connect to upstream task %s at %s: %v\n", tl.Config.TaskID, senderTaskID, upstreamAddr, err)
		return
	}
	defer conn.Close()

	encoder := json.NewEncoder(conn)
	if err := encoder.Encode(ack); err != nil {
		fmt.Printf("Task %s: Failed to send ACK: %v\n", tl.Config.TaskID, err)
		return
	}

	fmt.Printf("Task %s: Sent ACK for tuple %s to upstream task %s\n", tl.Config.TaskID, tupleID, senderTaskID)
}

// initializeOutputConnections establishes persistent connections to all downstream tasks
func (tl *TaskListener) initializeOutputConnections() error {
	tl.connMu.Lock()
	defer tl.connMu.Unlock()

	for downstreamTaskID, downstreamAddr := range tl.Config.OutputTargets {
		conn, err := net.Dial("tcp", downstreamAddr)
		if err != nil {
			fmt.Printf("Task %s: Failed to connect to downstream task %s at %s: %v\n", tl.Config.TaskID, downstreamTaskID, downstreamAddr, err)
			// Don't fail completely - we'll retry on-demand
			continue
		}

		tl.OutputConns[downstreamTaskID] = conn
		tl.OutputEncoders[downstreamTaskID] = json.NewEncoder(conn)
		fmt.Printf("Task %s: Established connection to downstream task %s at %s\n", tl.Config.TaskID, downstreamTaskID, downstreamAddr)
	}

	return nil
}

// getOrCreateConnection gets an existing connection or creates a new one
func (tl *TaskListener) getOrCreateConnection(downstreamTaskID string, downstreamAddr string) (net.Conn, *json.Encoder, error) {
	tl.connMu.RLock()
	conn, exists := tl.OutputConns[downstreamTaskID]
	encoder, encoderExists := tl.OutputEncoders[downstreamTaskID]
	tl.connMu.RUnlock()

	// If connection exists and is valid, return it
	// We'll detect broken connections when we try to write
	if exists && encoderExists && conn != nil {
		return conn, encoder, nil
	}

	// Create new connection
	tl.connMu.Lock()
	defer tl.connMu.Unlock()

	// Double-check after acquiring write lock (another goroutine might have created it)
	if existingConn, exists := tl.OutputConns[downstreamTaskID]; exists && existingConn != nil {
		if existingEncoder, encoderExists := tl.OutputEncoders[downstreamTaskID]; encoderExists {
			return existingConn, existingEncoder, nil
		}
	}

	newConn, err := net.Dial("tcp", downstreamAddr)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to connect to downstream task %s at %s: %w", downstreamTaskID, downstreamAddr, err)
	}

	newEncoder := json.NewEncoder(newConn)
	tl.OutputConns[downstreamTaskID] = newConn
	tl.OutputEncoders[downstreamTaskID] = newEncoder

	fmt.Printf("Task %s: Established/reconnected to downstream task %s at %s\n", tl.Config.TaskID, downstreamTaskID, downstreamAddr)
	return newConn, newEncoder, nil
}

// forwardTuple forwards a tuple to downstream tasks using persistent connections
func (tl *TaskListener) forwardTuple(tuple *Tuple) {
	// Forward to all downstream tasks
	for downstreamTaskID, downstreamAddr := range tl.Config.OutputTargets {
		conn, encoder, err := tl.getOrCreateConnection(downstreamTaskID, downstreamAddr)
		if err != nil {
			fmt.Printf("Task %s: Failed to get connection to downstream task %s: %v\n", tl.Config.TaskID, downstreamTaskID, err)
			continue
		}

		// Use the persistent connection to send the tuple
		if err := encoder.Encode(tuple); err != nil {
			fmt.Printf("Task %s: Failed to forward tuple to %s: %v (connection may be broken, will retry)\n", tl.Config.TaskID, downstreamTaskID, err)
			// Remove broken connection so it will be recreated on next send
			tl.connMu.Lock()
			delete(tl.OutputConns, downstreamTaskID)
			delete(tl.OutputEncoders, downstreamTaskID)
			tl.connMu.Unlock()
			conn.Close()
			continue
		}

		fmt.Printf("Task %s: Forwarded tuple ID=%s to downstream task %s\n", tl.Config.TaskID, tuple.ID, downstreamTaskID)
	}
}

// startSourceTask starts emitting tuples for a source task (stage 0)
func (tl *TaskListener) startSourceTask() {
	fmt.Printf("Task %s: Starting source task - reading from %s\n", tl.Config.TaskID, tl.Config.SourceDir)

	if tl.Config.SourceDir == "" {
		fmt.Printf("Task %s: SourceDir is empty, cannot read files\n", tl.Config.TaskID)
		return
	}

	// Ensure SourceDir is an absolute path
	sourceDir := tl.Config.SourceDir
	if !filepath.IsAbs(sourceDir) {
		absPath, err := filepath.Abs(sourceDir)
		if err != nil {
			fmt.Printf("Task %s: Failed to convert SourceDir to absolute path: %v\n", tl.Config.TaskID, err)
			// Try to use it as-is
		} else {
			sourceDir = absPath
			fmt.Printf("Task %s: Converted SourceDir to absolute path: %s\n", tl.Config.TaskID, sourceDir)
		}
	}

	// Check if source directory exists
	fileInfo, err := os.Stat(sourceDir)
	if err != nil {
		fmt.Printf("Task %s: SourceDir does not exist: %s, error: %v\n", tl.Config.TaskID, sourceDir, err)
		return
	}

	// If it's a file, read it directly; if it's a directory, read all files in it
	if !fileInfo.IsDir() {
		// It's a single file, read it directly
		fmt.Printf("Task %s: SourceDir is a file, reading directly: %s\n", tl.Config.TaskID, sourceDir)
		fileName := filepath.Base(sourceDir)
		delay := time.Duration(0)
		if tl.Config.InputRate > 0 {
			delay = time.Second / time.Duration(tl.Config.InputRate)
		}
		tl.readFileAndEmitTuples(sourceDir, fileName, delay)
		return
	}

	// Read all files from HyDFS source directory
	files, err := os.ReadDir(sourceDir)
	if err != nil {
		fmt.Printf("Task %s: Failed to read source directory %s: %v\n", tl.Config.TaskID, sourceDir, err)
		return
	}

	// Calculate rate limiting delay if InputRate is specified
	var delay time.Duration
	if tl.Config.InputRate > 0 {
		delay = time.Second / time.Duration(tl.Config.InputRate)
	}

	// Process each file
	for _, file := range files {
		if file.IsDir() {
			continue
		}

		filePath := filepath.Join(sourceDir, file.Name())
		tl.readFileAndEmitTuples(filePath, file.Name(), delay)
	}

	fmt.Printf("Task %s: Finished reading all files from source directory\n", tl.Config.TaskID)
}

// readFileAndEmitTuples reads a file and emits tuples for each line
func (tl *TaskListener) readFileAndEmitTuples(filePath string, fileName string, delay time.Duration) {
	file, err := os.Open(filePath)
	if err != nil {
		fmt.Printf("Task %s: Failed to open file %s: %v\n", tl.Config.TaskID, filePath, err)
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
			ID:        fmt.Sprintf("%s-%s-%d", tl.Config.TaskID, fileName, lineNumber),
			Key:       fmt.Sprintf("%s:%d", fileName, lineNumber),
			Value:     line,
			Timestamp: time.Now(),
			BatchID:   fileName, // Use filename as batch ID
			SenderID:  tl.Config.TaskID,
		}

		// Forward tuple to downstream tasks
		tl.forwardTuple(tuple)

		// Rate limiting: sleep if InputRate is specified
		if delay > 0 {
			time.Sleep(delay)
		}
	}

	if err := scanner.Err(); err != nil {
		fmt.Printf("Task %s: Error reading file %s: %v\n", tl.Config.TaskID, filePath, err)
		return
	}

	fmt.Printf("Task %s: Read %d lines from file %s\n", tl.Config.TaskID, lineNumber, fileName)
}

// loadTaskConfig loads task configuration from a JSON file
func loadTaskConfig(configPath string) (*TaskConfig, error) {
	data, err := os.ReadFile(configPath)
	if err != nil {
		return nil, fmt.Errorf("failed to read task config file: %w", err)
	}

	var config TaskConfig
	err = json.Unmarshal(data, &config)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal task config: %w", err)
	}

	return &config, nil
}
