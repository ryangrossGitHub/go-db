package main

import (
	"fmt"
	"time"
)

// DeadlockDetector runs as a background supervisor thread
type DeadlockDetector struct {
	lockManager *LockManager
	txManager   *TransactionManager
	interval    time.Duration
	stopChan    chan struct{}
}

func NewDeadlockDetector(lm *LockManager, tm *TransactionManager, checkInterval time.Duration) *DeadlockDetector {
	return &DeadlockDetector{
		lockManager: lm,
		txManager:   tm,
		interval:    checkInterval,
		stopChan:    make(chan struct{}),
	}
}

// Start spawns the background loop running in its own Go goroutine
func (dd *DeadlockDetector) Start() {
	go func() {
		ticker := time.NewTicker(dd.interval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				dd.CheckAndResolveDeadlocks()
			case <-dd.stopChan:
				return
			}
		}
	}()
}

func (dd *DeadlockDetector) Stop() {
	close(dd.stopChan)
}

// CheckAndResolveDeadlocks builds the dependency graph and aborts cyclic transactions
func (dd *DeadlockDetector) CheckAndResolveDeadlocks() {
	// 1. Fetch a clean snapshot of dependencies from the Lock Manager
	edges := dd.lockManager.GetWaitsForSnapshot()
	if len(edges) == 0 {
		return // No active dependencies; skip processing
	}

	// 2. Construct an Adjacency List representing our Waits-For Graph
	graph := make(map[uint64][]uint64)
	for _, edge := range edges {
		u, v := edge[0], edge[1]
		graph[u] = append(graph[u], v)
	}

	// 3. Cycle Detection using Depth-First Search (DFS)
	// Track node exploration states: 0 = Unvisited, 1 = Visiting, 2 = Fully Processed
	visited := make(map[uint64]int)
	var path []uint64
	var deadlockedTx uint64 = 0

	var dfs func(node uint64) bool
	dfs = func(node uint64) bool {
		visited[node] = 1 // Mark as currently exploring (Grey)
		path = append(path, node)

		for _, neighbor := range graph[node] {
			if visited[neighbor] == 1 {
				// FOUND A CYCLE! A closed dependency loop exists.
				// Select the current neighbor node as the victim transaction to terminate
				deadlockedTx = neighbor
				return true
			}
			if visited[neighbor] == 0 {
				if dfs(neighbor) {
					return true
				}
			}
		}

		path = path[:len(path)-1]
		visited[node] = 2 // Mark as fully completed (Black)
		return false
	}

	// Run DFS from every node in the graph
	for node := range graph {
		if visited[node] == 0 {
			if dfs(node) {
				break // Stop at the first cycle found to prevent collision cascades
			}
		}
	}

	// 4. VICTIM RESOLUTION MATRIX
	if deadlockedTx != 0 {
		fmt.Printf("[DEADLOCK DETECTOR] Detected cyclical freeze! Breaking cycle by aborting victim Transaction %d...\n", deadlockedTx)
		
		// Fetch the active transaction context from our state tables
		dd.txManager.mu.Lock()
		tx, exists := dd.txManager.activeTxTable[deadlockedTx]
		dd.txManager.mu.Unlock()

		if exists {
			// Forcibly abort the transaction. This rolls back its memory pages using 
			// the WAL, writes a TxAbort token, and instantly releases all its held locks.
			err := dd.txManager.Abort(tx)
			if err != nil {
				fmt.Printf("[DEADLOCK DETECTOR] Critical error executing force abort on Tx %d: %v\n", deadlockedTx, err)
			} else {
				fmt.Printf("[DEADLOCK DETECTOR] Tx %d aborted cleanly. Deadlock broken successfully.\n", deadlockedTx)
			}
		}
	}
}
