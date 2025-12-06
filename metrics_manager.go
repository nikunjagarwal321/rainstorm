package main

import "time"

// TaskMetrics represents metrics for a task
type TaskMetrics struct {
	TaskID          string
	TuplesProcessed int64
	TuplesSent      int64
	TuplesReceived  int64
	Throughput      float64 // Tuples per second
}

// TODO: Add a metrcis manager and add it in EOM

// metricsHistory holds previous metrics snapshot data used to compute throughput.
type metricsHistory struct {
	LastProcessed int64
	LastReceived  int64
	LastReported  time.Time
}

// incrementTaskMetrics safely increments per-task counters (by 1) based on boolean flags, lazily creating TaskMetrics if needed.
func (nm *NodeManager) incrementTaskMetrics(taskID string, incSent, incReceived bool) {
	if taskID == "" {
		return
	}

	nm.mu.Lock()
	defer nm.mu.Unlock()

	metrics, exists := nm.Metrics[taskID]
	if !exists {
		metrics = &TaskMetrics{TaskID: taskID}
		nm.Metrics[taskID] = metrics
	}

	if incSent {
		metrics.TuplesSent++
	}

	if incReceived {
		metrics.TuplesReceived++
	}
}

// collectAndSendMetrics collects current metrics and task status, then sends to leader
func (nm *NodeManager) collectAndSendMetrics() {
	if nm.leaderAddress == "" {
		// Leader address not set yet, skip this cycle
		return
	}

	nm.mu.Lock()
	now := time.Now()

	// Check process status for all tasks and update TaskStatus accordingly
	for taskID, taskInfo := range nm.TaskInfos {
		alive := nm.isProcessAlive(taskInfo.Process)
		if !alive && nm.TaskStatus[taskID] == TaskRunning {
			// Process died but status was still running - update to failed
			nm.TaskStatus[taskID] = TaskFailed
			LogInfo(true, "NodeManager: Task %s process (PID: %d) is dead, updating status to Failed", taskID, taskInfo.PID)
		}
	}

	// Update throughput for each task based on TuplesReceived delta over time
	for taskID, metrics := range nm.Metrics {
		history := nm.metricsHistory[taskID]
		intervalSeconds := metricsCollectionInterval.Seconds()
		var delta int64

		if history.LastReported.IsZero() {
			// First report: treat the cumulative received count as occurring over the default interval
			delta = metrics.TuplesReceived
		} else {
			if elapsed := now.Sub(history.LastReported).Seconds(); elapsed > 0 {
				intervalSeconds = elapsed
			}
			delta = metrics.TuplesReceived - history.LastReceived
			if delta < 0 {
				// Guard against counter reset; treat as absolute value since last snapshot
				delta = metrics.TuplesReceived
			}
		}

		if intervalSeconds > 0 {
			metrics.Throughput = float64(delta) / intervalSeconds
		} else {
			metrics.Throughput = 0
		}

		nm.metricsHistory[taskID] = metricsHistory{
			LastProcessed: metrics.TuplesProcessed,
			LastReceived:  metrics.TuplesReceived,
			LastReported:  now,
		}

	}

	// Collect task metrics
	taskMetrics := make([]*TaskMetrics, 0, len(nm.Metrics))
	for _, metrics := range nm.Metrics {
		// Create a copy to avoid race conditions
		metricsCopy := *metrics
		taskMetrics = append(taskMetrics, &metricsCopy)
	}

	// Collect task status
	taskStatus := make([]*TaskStatusReport, 0, len(nm.TaskStatus))
	for taskID, status := range nm.TaskStatus {
		taskStatus = append(taskStatus, &TaskStatusReport{
			TaskID: taskID,
			Status: status,
		})
	}
	nm.mu.Unlock()

	// Create report
	report := &NodeMetricsReport{
		NodeID:      nm.NodeID,
		TaskMetrics: taskMetrics,
		TaskStatus:  taskStatus,
	}

	// Send to leader via RPC
	if nm.server != nil {
		_, err := CallReportMetrics(nm.leaderAddress, report, nm.server)
		if err != nil {
			LogError(true, "NodeManager: Failed to send metrics to leader %s: %v", nm.leaderAddress, err)
		} else {
			LogInfo(false, "NodeManager: Sent metrics to leader (tasks: %d, metrics: %d)", len(taskStatus), len(taskMetrics))
		}
	}
}

// startMonitor starts a goroutine that periodically collects metrics and task status
// and sends them to the leader
func (nm *NodeManager) startMonitor() {
	// Monitor interval: collect and send metrics every metricsCollectionInterval
	ticker := time.NewTicker(metricsCollectionInterval)
	defer ticker.Stop()

	for range ticker.C {
		nm.collectAndSendMetrics()
	}
}
