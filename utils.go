package main

import (
	"crypto/sha1"
	"fmt"
	"hash/fnv"
	"math/big"
	"sort"
	"strconv"
	"strings"
)

// HashToMbits takes any input string (could be "IP:port" or a filename)
// and hashes it down to an m-bit decimal value using Config.HashBits.
func HashToMbits(input string) big.Int {
	// Compute SHA-1 hash
	hash := sha1.Sum([]byte(input))

	// Convert hash to big.Int
	hashInt := new(big.Int).SetBytes(hash[:])

	// Truncate to m bits: hash % 2^m
	mod := new(big.Int).Lsh(big.NewInt(1), uint(Config.HashBits))
	hashInt.Mod(hashInt, mod)

	return *hashInt
}

// GetAddressFromID extracts address from member ID
func GetAddressFromID(memberID string) string {
	lastDash := strings.LastIndex(memberID, "-")
	if lastDash == -1 {
		return ""
	}
	return memberID[:lastDash]
}

// convertToGRPCAddress converts UDP address to gRPC address (port + 1000)
func convertToGRPCAddress(udpAddr string) string {
	parts := strings.Split(udpAddr, ":")
	if len(parts) != 2 {
		return udpAddr
	}

	host := parts[0]
	port, err := strconv.Atoi(parts[1])
	if err != nil {
		return udpAddr
	}

	grpcPort := port + 1000
	return fmt.Sprintf("%s:%d", host, grpcPort)
}

// hashKey hashes a key string to a uint32 value for routing
func hashKey(key string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(key))
	return h.Sum32()
}

// selectTaskByKey selects a task from a list of tasks based on key hashing.
// When autoscale is enabled and a leader is present, this function will use
// the leader's current topology and task statuses to determine the current
// set of running stage-1 tasks, so that routing reflects dynamic autoscaling.
// Otherwise, it falls back to the provided tasks slice.
func selectTaskByKey(key string, tasks []*Task) *Task {
	candidates := tasks

	// If we have a leader with autoscale enabled, prefer the current set of
	// running stage-1 tasks from the leader's topology.
	if globalServer != nil && globalServer.Leader != nil {
		l := globalServer.Leader
		l.mu.RLock()
		job := l.JobSpec
		topology := l.Topology
		taskStatuses := l.TaskStatuses
		l.mu.RUnlock()

		if job != nil && job.Autoscale && topology != nil {
			dynamic := make([]*Task, 0)
			for _, t := range topology.Tasks {
				if t.Stage != 1 {
					continue
				}
				// Prefer tasks that are reported as running when status is known.
				if status, ok := taskStatuses[t.TaskID]; ok && status != TaskRunning {
					continue
				}
				dynamic = append(dynamic, t)
			}
			if len(dynamic) > 0 {
				candidates = dynamic
			}
		}
	}

	if len(candidates) == 0 {
		return nil
	}

	// Sort tasks by TaskID for deterministic routing
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].TaskID < candidates[j].TaskID
	})

	// Hash the key and select task using modulo
	hash := hashKey(key)
	selectedIndex := int(hash) % len(candidates)
	return candidates[selectedIndex]
}
