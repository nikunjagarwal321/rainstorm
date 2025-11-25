package main

import (
	"encoding/json"
	"fmt"
	"net"
	"strconv"
)

// RainstormMessage represents a message sent over the Rainstorm TCP RPC connection
type RainstormMessage struct {
	Type    string          `json:"type"`    // Message type (e.g., "TUPLE", "ACK", "CONTROL")
	Payload json.RawMessage `json:"payload"` // Message payload (JSON)
}

// startRainstormListener starts a TCP listener on port+2000 that can access NodeManager
func (s *Server) startRainstormListener() {
	// Extract port from server address and add 2000
	_, portStr, err := net.SplitHostPort(s.Addr)
	if err != nil {
		LogError(true, "Failed to parse server address for Rainstorm listener: %v", err)
		return
	}

	port, err := strconv.Atoi(portStr)
	if err != nil {
		LogError(true, "Failed to parse port for Rainstorm listener: %v", err)
		return
	}

	rainstormPort := port + 2000
	host, _, _ := net.SplitHostPort(s.Addr)
	rainstormAddr := fmt.Sprintf("%s:%d", host, rainstormPort)

	// Start TCP listener
	listener, err := net.Listen("tcp", rainstormAddr)
	if err != nil {
		LogError(true, "Failed to start Rainstorm listener on %s: %v", rainstormAddr, err)
		return
	}
	defer listener.Close()

	LogInfo(true, "Rainstorm TCP listener started on %s (can access NodeManager)", rainstormAddr)
	ConsolePrintf("Rainstorm TCP listener started on %s\n", rainstormAddr)

	// Accept connections and handle messages
	for {
		conn, err := listener.Accept()
		if err != nil {
			LogError(true, "Rainstorm listener accept error: %v", err)
			continue
		}

		// Handle each connection in a separate goroutine
		go s.handleRainstormConnection(conn)
	}
}

// handleRainstormConnection handles a single TCP connection for Rainstorm messages
func (s *Server) handleRainstormConnection(conn net.Conn) {
	defer conn.Close()

	LogInfo(true, "Rainstorm: Accepted connection from %s", conn.RemoteAddr())

	decoder := json.NewDecoder(conn)
	encoder := json.NewEncoder(conn)

	for {
		var msg RainstormMessage
		if err := decoder.Decode(&msg); err != nil {
			// Connection closed or error
			LogInfo(true, "Rainstorm: Connection closed from %s: %v", conn.RemoteAddr(), err)
			return
		}

		// Route message based on type
		response, err := s.routeRainstormMessage(&msg)
		if err != nil {
			LogError(true, "Rainstorm: Error routing message type %s: %v", msg.Type, err)
			// Send error response
			errorResp := map[string]interface{}{
				"success": false,
				"error":   err.Error(),
			}
			encoder.Encode(errorResp)
			continue
		}

		// Send response if any
		if response != nil {
			if err := encoder.Encode(response); err != nil {
				LogError(true, "Rainstorm: Failed to send response: %v", err)
				return
			}
		}
	}
}

// routeRainstormMessage routes incoming messages to appropriate handlers based on message type
func (s *Server) routeRainstormMessage(msg *RainstormMessage) (interface{}, error) {
	switch msg.Type {
	case "TUPLE":
		return s.handleTupleMessage(msg.Payload)
	case "ACK":
		return s.handleACKMessage(msg.Payload)
	case "CONTROL":
		return s.handleControlMessage(msg.Payload)
	default:
		return nil, fmt.Errorf("unknown message type: %s", msg.Type)
	}
}

// handleTupleMessage handles tuple messages
func (s *Server) handleTupleMessage(payload json.RawMessage) (interface{}, error) {
	var tuple Tuple
	if err := json.Unmarshal(payload, &tuple); err != nil {
		return nil, fmt.Errorf("failed to unmarshal tuple: %w", err)
	}

	LogInfo(true, "Rainstorm: Received tuple ID=%s, TaskID=%s", tuple.ID, tuple.TaskID)

	// Check if NodeManager is available
	if s.NodeManager == nil {
		return nil, fmt.Errorf("NodeManager is not available")
	}

	// Get task info for the target task (thread-safe)
	taskInfo, exists := s.NodeManager.GetTaskInfo(tuple.TaskID)
	if !exists {
		return nil, fmt.Errorf("task %s not found on this node", tuple.TaskID)
	}

	// Check if task is running (thread-safe access via GetTaskStatus if it exists, or direct access)
	// For now, we'll access directly since GetTaskInfo already uses the mutex
	s.NodeManager.mu.RLock()
	taskStatus := s.NodeManager.TaskStatus[tuple.TaskID]
	s.NodeManager.mu.RUnlock()

	if taskStatus != TaskRunning {
		return nil, fmt.Errorf("task %s is not running (status: %d)", tuple.TaskID, taskStatus)
	}

	// Write tuple to the task's stdin pipe
	if taskInfo.Stdin == nil {
		return nil, fmt.Errorf("stdin pipe not available for task %s", tuple.TaskID)
	}

	// Marshal tuple to JSON and write to stdin
	tupleJSON, err := json.Marshal(tuple)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal tuple: %w", err)
	}

	// Write tuple as JSON line (newline-terminated)
	if _, err := taskInfo.Stdin.Write(append(tupleJSON, '\n')); err != nil {
		return nil, fmt.Errorf("failed to write tuple to task stdin: %w", err)
	}

	LogInfo(true, "Rainstorm: Routed tuple ID=%s to task %s (PID=%d)", tuple.ID, tuple.TaskID, taskInfo.PID)

	return map[string]interface{}{
		"success": true,
		"message": "Tuple routed to task",
		"task_id": tuple.TaskID,
	}, nil
}

// handleACKMessage handles ACK messages
func (s *Server) handleACKMessage(payload json.RawMessage) (interface{}, error) {
	var ack map[string]string
	if err := json.Unmarshal(payload, &ack); err != nil {
		return nil, fmt.Errorf("failed to unmarshal ACK: %w", err)
	}

	tupleID := ack["tuple_id"]
	taskID := ack["task_id"]

	LogInfo(true, "Rainstorm: Received ACK for tuple %s from task %s", tupleID, taskID)

	// TODO: Process ACK
	// Access NodeManager via s.NodeManager

	return map[string]interface{}{
		"success": true,
		"message": "ACK received",
	}, nil
}

// handleControlMessage handles control messages (start, stop, etc.)
func (s *Server) handleControlMessage(payload json.RawMessage) (interface{}, error) {
	var control map[string]interface{}
	if err := json.Unmarshal(payload, &control); err != nil {
		return nil, fmt.Errorf("failed to unmarshal control message: %w", err)
	}

	action := control["action"].(string)
	LogInfo(true, "Rainstorm: Received control message: action=%s", action)

	// TODO: Handle control actions (start, stop, etc.)
	// Access NodeManager via s.NodeManager

	return map[string]interface{}{
		"success": true,
		"message": fmt.Sprintf("Control action %s processed", action),
	}, nil
}
