package main

import (
	"encoding/json"
	"fmt"
	"os"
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

	// TODO: Initialize logger for task listener process
	// TODO: Start listening on port and process tuples
	// TODO: Handle tuple processing, ACKs, forwarding, etc.
	// TODO: Use config.InputTasks to send ACKs
	// TODO: Use config.OutputTargets to forward tuples
	// TODO: Use config.ExactlyOnce for duplicate detection

	// For now, keep the process running
	// This will be implemented when we add tuple processing logic
	select {} // Block forever (will be replaced with actual listener logic)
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
