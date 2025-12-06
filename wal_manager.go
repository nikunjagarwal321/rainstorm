package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// applyWalRecord merges a single WAL record into in-memory exactly-once state.
// It centralizes ACK/PROCESSED handling for reuse across restore paths.
// isRestore indicates whether this is being called from restore context (e.g., restoreFromLogs).
// When isRestore is true, ACKs are not sent for received tuples.
func (eom *ExactlyOnceManager) applyWalRecord(recType string, tupleID string, payload json.RawMessage, isRestore bool) {
	if eom == nil {
		return
	}

	switch recType {
	case "ACK":
		eom.RemoveACKedTuple(tupleID)
	case "PROCESSED":
		var processedTuple ProcessedTuple
		if err := json.Unmarshal(payload, &processedTuple); err != nil {
			LogError(true, "ExactlyOnce: Failed to unmarshal PROCESSED payload during merge for tuple %s: %v", tupleID, err)
			return
		}
		eom.mu.Lock()
		var receivedTuple *ReceivedTuple
		if processedTuple.ReceivedTuple != nil {
			eom.receivedTuples[tupleID] = processedTuple.ReceivedTuple
			receivedTuple = processedTuple.ReceivedTuple
		}
		eom.mu.Unlock()

		// Send ACK for the received tuple only if not restoring from logs
		if receivedTuple != nil && !isRestore {
			eom.sendAckForReceivedTuple(receivedTuple)
		}

		// Forward the tuple to downstream if it exists and we have necessary context
		eom.forwardTupleToDownstreamFromWal(&processedTuple)
	default:
		LogInfo(true, "ExactlyOnce: Ignoring unknown WAL record type=%s id=%s", recType, tupleID)
	}
}

// forwardTupleToDownstreamFromWal forwards a tuple from a PROCESSED WAL record to downstream.
// It handles retrieving TaskInfo and calling the NodeManager's forwardTupleToDownstream method.
func (eom *ExactlyOnceManager) forwardTupleToDownstreamFromWal(processedTuple *ProcessedTuple) {
	if processedTuple.ToSendTuple == nil || processedTuple.ToSendTuple.Tuple == nil {
		return
	}

	if eom.nm == nil || eom.task == nil {
		LogError(true, "ExactlyOnce: Cannot forward tuple - NodeManager or Task is nil")
		return
	}

	// Get TaskInfo from NodeManager
	eom.nm.mu.RLock()
	taskInfo, exists := eom.nm.TaskInfos[eom.task.TaskID]
	eom.nm.mu.RUnlock()

	if !exists || taskInfo == nil {
		LogError(true, "ExactlyOnce: Cannot forward tuple %s - TaskInfo not found for task %s",
			processedTuple.ToSendTuple.Tuple.ID, eom.task.TaskID)
		return
	}

	eom.nm.forwardTupleToDownstream(
		eom.task,
		taskInfo,
		processedTuple.ToSendTuple.Tuple,
		processedTuple.ToSendTuple.OriginalID,
	)
}

// sendAckForReceivedTuple sends an ACK for a received tuple during WAL replay.
// It calls the Server's sendACKForTuple method if the necessary components are available.
func (eom *ExactlyOnceManager) sendAckForReceivedTuple(receivedTuple *ReceivedTuple) {
	if receivedTuple == nil {
		return
	}

	if eom.nm == nil || eom.nm.server == nil || eom.task == nil {
		LogError(true, "ExactlyOnce: Cannot send ACK - NodeManager, Server, or Task is nil")
		return
	}

	eom.nm.server.sendACKForTuple(receivedTuple.TupleID, receivedTuple.SenderID, eom.task)
}

// logRecord writes a single JSON log line with the given type, tuple ID, and optional payload.
// The payload should be a serializable struct (e.g., *ReceivedTuple or *SentTuple) or nil.
func (eom *ExactlyOnceManager) logRecord(recType string, tupleID string, payload interface{}) {
	rec := map[string]interface{}{
		"type":     recType,
		"tuple_id": tupleID,
	}
	if payload != nil {
		rec["payload"] = payload
	}

	data, err := json.Marshal(rec)
	if err != nil {
		LogError(true, "ExactlyOnce: Failed to marshal %s log record (ID=%s): %v", recType, tupleID, err)
		return
	}

	// Prepare the actual log line (JSON + newline) and place it into the in-memory
	// write buffer. The buffer will be written and fsynced in batches when
	// FlushAndGetPendingAcks is invoked.
	line := append(data, '\n')
	eom.writeBuffer = append(eom.writeBuffer, line...)
}

// MergeWalForTask merges the WAL of a killed task into the WAL of a surviving
// task on this node. It does this purely via existing HyDFS operations:
//  1. GET the old task's WAL file from HyDFS to this node
//  2. Use the existing HyDFS append path (handleAppend) to append that local
//     file as a single append into the surviving task's WAL file in HyDFS.
func (nm *NodeManager) MergeWalForTask(oldTaskID, keepTaskID string) error {
	if nm.server == nil {
		return fmt.Errorf("server is nil")
	}

	if oldTaskID == "" || keepTaskID == "" {
		return fmt.Errorf("oldTaskID or keepTaskID is empty")
	}

	oldWalHyDFS := "wal-" + oldTaskID + ".log"
	keepWalHyDFS := "wal-" + keepTaskID + ".log"

	LogInfo(true, "NodeManager: Merging WAL %s into %s", oldWalHyDFS, keepWalHyDFS)

	// Step 1: GET old WAL from HyDFS to this node using existing HyDFS get path.
	// This will download wal-oldTaskID.log into the node's LocalDirectory.
	nm.server.handleGet(oldWalHyDFS, oldWalHyDFS)

	// Step 2: Use existing HyDFS append API to append srcPath into keepWalHyDFS.
	localDir := nm.server.LocalDirectory
	if localDir == "" {
		localDir = "."
	}

	srcPath := filepath.Join(localDir, oldWalHyDFS)

	// If the source file doesn't exist (e.g., WAL was never created), just log and return.
	if _, err := os.Stat(srcPath); err != nil {
		if os.IsNotExist(err) {
			LogInfo(true, "NodeManager: No WAL file %s found to merge (nothing to do)", srcPath)
			return nil
		}
		return fmt.Errorf("failed to stat WAL file %s: %w", srcPath, err)
	}

	// Merge the old WAL's REC/SENT/ACK records into the surviving task's
	// ExactlyOnceManager in-memory state, if available.
	nm.mu.RLock()
	keepTaskInfo, exists := nm.TaskInfos[keepTaskID]
	nm.mu.RUnlock()
	if exists && keepTaskInfo != nil && keepTaskInfo.ExactlyOnceMgr != nil {
		LogInfo(true, "NodeManager: Merging in-memory exactly-once state for keep task %s from WAL %s", keepTaskID, srcPath)
		keepTaskInfo.ExactlyOnceMgr.mergeStateFromLocalWal(srcPath)
	} else {
		LogInfo(true, "NodeManager: No ExactlyOnceMgr for keep task %s; skipping in-memory state merge", keepTaskID)
	}

	LogInfo(true, "NodeManager: Appending merged WAL file %s into HyDFS file %s", srcPath, keepWalHyDFS)
	nm.server.handleAppend(srcPath, keepWalHyDFS)

	return nil
}

// restoreFromLogs reconstructs receivedTuples and sentTuples from existing
// logs. It first tries to fetch the unified WAL for this task from HyDFS
// (using the same "wal-<taskID>.log" naming that AppendOrCreateFromBuffer
// uses), and falls back to any local log file if HyDFS is unavailable.
// The log is assumed to contain JSON lines written via logRecord, possibly in
// a single unified log (inputLog) or in legacy split logs (input/output).
func (eom *ExactlyOnceManager) restoreFromLogs() {
	// Source tasks don't maintain a WAL.
	if eom.isSource {
		return
	}

	var logReader *os.File

	// 1. Best-effort: check for WAL in HyDFS via metadata, then fetch it.
	if eom.nm != nil && eom.nm.server != nil && eom.walFileName != "" {
		walName := eom.walFileName

		// First, use LS-style metadata checks (GetFileMetadata on target nodes)
		// to see if this WAL file exists anywhere. If it doesn't, skip restore.
		fileHash := HashToMbits(walName)
		targetMembers := eom.nm.server.findTargetNodes(fileHash, Config.ReplicationFactor)

		exists := false
		for _, member := range targetMembers {
			resp, err := GetFileMetadata(member.Address, eom.nm.server, walName)
			if err != nil {
				continue
			}
			if resp == nil || !resp.Success || resp.Metadata == nil || resp.Metadata.Files == nil {
				continue
			}
			if _, ok := resp.Metadata.Files[walName]; ok {
				exists = true
				break
			}
		}

		if exists {
			// Ask HyDFS to fetch the WAL file for this task from the
			// appropriate replicas onto the local node. This reuses the
			// existing get path (handleGet / ReceiveFileFromNode).
			eom.nm.server.handleGet(walName, walName)

			localDir := eom.nm.server.LocalDirectory
			if localDir == "" {
				localDir = "."
			}
			localPath := filepath.Join(localDir, walName)

			f, err := os.Open(localPath)
			if err == nil {
				logReader = f
				defer f.Close()
			}
		}
	}

	if logReader == nil {
		return
	}

	if _, err := logReader.Seek(0, io.SeekStart); err != nil {
		return
	}

	// Restore tuples and state from the chosen log. This log may contain
	// REC (received), SENT (sent downstream), PROCESSED (paired receive/send),
	// and ACK (acknowledged) records.
	scanner := bufio.NewScanner(logReader)
	for scanner.Scan() {
		line := scanner.Bytes()
		// Skip pure newline / empty separator lines that may have been injected
		// when files were merged via HyDFS GET.
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}

		var rec struct {
			Type    string          `json:"type"`
			TupleID string          `json:"tuple_id"`
			Payload json.RawMessage `json:"payload,omitempty"`
		}
		if err := json.Unmarshal(line, &rec); err != nil {
			LogError(true, "ExactlyOnce: Failed to unmarshal input.log record: %v", err)
			continue
		}

		eom.applyWalRecord(rec.Type, rec.TupleID, rec.Payload, true)
	}
	if err := scanner.Err(); err != nil {
		LogError(true, "ExactlyOnce: Error scanning input.log: %v", err)
	}

	// Only log if we actually restored something from the log.
	if len(eom.receivedTuples) > 0 || len(eom.sentTuples) > 0 {
		LogInfo(true, "ExactlyOnce: Restored %d received tuples and %d pending sent tuples from log",
			len(eom.receivedTuples), len(eom.sentTuples))
	}
}

// mergeStateFromLocalWal merges REC/SENT/ACK records from a local WAL file
// into this ExactlyOnceManager's in-memory maps. It does not change the
// walFileName or perform any HyDFS operations; callers are responsible for
// having already fetched the WAL locally.
func (eom *ExactlyOnceManager) mergeStateFromLocalWal(localPath string) {
	if eom == nil || localPath == "" {
		return
	}

	f, err := os.Open(localPath)
	if err != nil {
		LogError(true, "ExactlyOnce: Failed to open WAL for merge (%s): %v", localPath, err)
		return
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}

		var rec struct {
			Type    string          `json:"type"`
			TupleID string          `json:"tuple_id"`
			Payload json.RawMessage `json:"payload,omitempty"`
		}
		if err := json.Unmarshal(line, &rec); err != nil {
			LogError(true, "ExactlyOnce: Failed to unmarshal WAL merge record: %v", err)
			continue
		}

		eom.applyWalRecord(rec.Type, rec.TupleID, rec.Payload, true)
	}

	if err := scanner.Err(); err != nil {
		LogError(true, "ExactlyOnce: Error scanning WAL during merge (%s): %v", localPath, err)
	}
}

// HandleBuffer processes all records in the writeBuffer by calling applyWalRecord for each line,
// then clears the buffer. This is used to replay buffered WAL records.
func (eom *ExactlyOnceManager) HandleBuffer() {
	if eom == nil {
		return
	}

	eom.mu.Lock()
	bufferCopy := make([]byte, len(eom.writeBuffer))
	copy(bufferCopy, eom.writeBuffer)
	eom.writeBuffer = eom.writeBuffer[:0] // Clear the buffer
	walFileName := eom.walFileName
	eom.mu.Unlock()

	if len(bufferCopy) == 0 {
		return
	}

	// Push buffer to HyDFS before processing
	if eom.nm != nil && eom.nm.server != nil && walFileName != "" {
		eom.nm.server.AppendOrCreateFromBuffer(walFileName, bufferCopy)
		LogInfo(true, "ExactlyOnce: Pushed %d bytes to HyDFS WAL file %s", len(bufferCopy), walFileName)
	}

	// Process each line in the buffer
	scanner := bufio.NewScanner(bytes.NewReader(bufferCopy))
	for scanner.Scan() {
		line := scanner.Bytes()
		// Skip empty lines
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}

		var rec struct {
			Type    string          `json:"type"`
			TupleID string          `json:"tuple_id"`
			Payload json.RawMessage `json:"payload,omitempty"`
		}
		if err := json.Unmarshal(line, &rec); err != nil {
			LogError(true, "ExactlyOnce: Failed to unmarshal buffer record: %v", err)
			continue
		}

		// Process the record (isRestore=false since this is processing current buffer, not restoring from logs)
		eom.applyWalRecord(rec.Type, rec.TupleID, rec.Payload, false)
	}

	if err := scanner.Err(); err != nil {
		LogError(true, "ExactlyOnce: Error scanning buffer: %v", err)
	}
}
