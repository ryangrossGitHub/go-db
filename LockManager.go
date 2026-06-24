package main

import (
	"errors"
	"sync"
	"fmt"
)

// LockMode defines whether a transaction wants to read or write
type LockMode uint8

const (
	Shared    LockMode = 1 // Read Lock
	Exclusive LockMode = 2 // Write Lock
)

// LockRequest represents a single transaction waiting for or holding a lock
type LockRequest struct {
	txID     uint64
	lockMode LockMode
	isGranted bool
}

// LockHead tracks the queue of all requests for a specific resource
type LockHead struct {
	mu          sync.Mutex
	cond        *sync.Cond
	mode        LockMode
	requestList []*LockRequest
}

// LockManager handles concurrency control using a global lock table
type LockManager struct {
	mu        sync.Mutex
	lockTable map[string]*LockHead // Keyed by resource string, e.g., "page-5" or "tuple-5-2"
}

// NewLockManager initializes a clean lock architecture
func NewLockManager() *LockManager {
	return &LockManager{
		lockTable: make(map[string]*LockHead),
	}
}

// Acquire requests a lock on a resource. This call blocks until granted.
func (lm *LockManager) Acquire(tx *Transaction, resourceID string, mode LockMode) error {
	lm.mu.Lock()
	head, exists := lm.lockTable[resourceID]
	if !exists {
		head = &LockHead{
			mode:        mode,
			requestList: make([]*LockRequest, 0),
		}
		head.cond = sync.NewCond(&head.mu)
		lm.lockTable[resourceID] = head
	}
	lm.mu.Unlock()

	head.mu.Lock()
	defer head.mu.Unlock()

	// 1. Create a request and append it to the tail of the queue
	req := &LockRequest{
		txID:     tx.TxID,
		lockMode: mode,
	}
	head.requestList = append(head.requestList, req)

	// 2. Loop until the lock compatibility checks pass
	for {
		if lm.isCompatible(head, req) {
			req.isGranted = true
			if mode == Exclusive {
				head.mode = Exclusive
			} else if head.mode != Exclusive {
				head.mode = Shared
			}
			return nil
		}

		// Look up if this transaction has been killed by the deadlock background loop
		// (Pass the active Transaction context directly into your Acquire parameters: Acquire(tx *Transaction, ...))
		if tx != nil && tx.IsAborted() {
			// Remove ourselves from the waiting queue so we don't leak resources
			for i, r := range head.requestList {
				if r.txID == tx.TxID {
					head.requestList = append(head.requestList[:i], head.requestList[i+1:]...)
					break
				}
			}
			head.cond.Broadcast() // Wake up next line items
			return fmt.Errorf("transaction %d was aborted by the deadlock detector", tx.TxID)
		}
		
		// Block thread safely until signaled by a releasing transaction
		head.cond.Wait()
	}
}

// Release unlocks a resource and wakes up the next compatible waiting transaction
func (lm *LockManager) Release(txID uint64, resourceID string) error {
	lm.mu.Lock()
	head, exists := lm.lockTable[resourceID]
	lm.mu.Unlock()

	if !exists {
		return errors.New("cannot release lock: resource not found in table")
	}

	head.mu.Lock()
	defer head.mu.Unlock()

	// 1. Find and remove the transaction's request from the queue
	foundIdx := -1
	for i, req := range head.requestList {
		if req.txID == txID && req.isGranted {
			foundIdx = i
			break
		}
	}

	if foundIdx == -1 {
		return errors.New("lock not held by this transaction")
	}

	head.requestList = append(head.requestList[:foundIdx], head.requestList[foundIdx+1:]...)

	// 2. Re-evaluate the prevailing lock state of the remaining active holders
	if len(head.requestList) == 0 {
		head.mode = 0 // Resource completely free
	} else {
		hasExclusive := false
		hasShared := false
		for _, r := range head.requestList {
			if r.isGranted {
				if r.lockMode == Exclusive {
					hasExclusive = true
				} else {
					hasShared = true
				}
			}
		}
		if hasExclusive {
			head.mode = Exclusive
		} else if hasShared {
			head.mode = Shared
		} else {
			head.mode = 0
		}
	}

	// 3. Wake up waiting threads to recheck compatibility
	head.cond.Broadcast()
	return nil
}

// isCompatible checks if a request can be granted based on classical lock rules
func (lm *LockManager) isCompatible(head *LockHead, req *LockRequest) bool {
	// If you are the absolute first request in the queue, you automatically win
	if head.requestList[0] == req {
		return true
	}

	// Exclusive locks require complete isolation (must be first in line)
	if req.lockMode == Exclusive {
		return false
	}

	// Shared locks can run concurrently, but only if no prior item is exclusive
	for _, priorReq := range head.requestList {
		if priorReq == req {
			break
		}
		if priorReq.lockMode == Exclusive {
			return false
		}
	}

	return head.mode != Exclusive
}

// GetWaitsForSnapshot inspects the lock table and builds a raw list of edges:
// [ [TxID_Waiting, TxID_Holding], ... ]
func (lm *LockManager) GetWaitsForSnapshot() [][]uint64 {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	var edges [][]uint64

	for _, head := range lm.lockTable {
		head.mu.Lock()
		
		// Find all transactions that have been granted locks on this resource
		var holders []uint64
		var waiters []uint64

		for _, req := range head.requestList {
			if req.isGranted {
				holders = append(holders, req.txID)
			} else {
				waiters = append(waiters, req.txID)
			}
		}

		// For every waiter, create a dependency link to every transaction 
		// currently holding the lock they want
		for _, waiter := range waiters {
			for _, holder := range holders {
				if waiter != holder { // Skip self-dependencies
					edges = append(edges, []uint64{waiter, holder})
				}
			}
		}
		
		head.mu.Unlock()
	}

	return edges
}
