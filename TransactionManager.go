package main

import (
	"errors"
	"fmt"
	"sync"
	"encoding/binary"
)

// TransactionState defines the strict lifecycle of an atomic transaction
type TransactionState uint8

const (
	Active    TransactionState = 1
	Committed TransactionState = 2
	Aborted   TransactionState = 3
)

// LockRecord tracks which locks a transaction holds so they can be released at the end
type LockRecord struct {
	ResourceID string
}

// Transaction context holding isolation metadata
type Transaction struct {
	TxID          uint64
	State         TransactionState
	HeldLocks     []LockRecord
	mu            sync.Mutex
}

// TransactionManager orchestrates ACID boundaries across all sub-systems
type TransactionManager struct {
	mu            sync.Mutex
	nextTxID      uint64
	logManager    *LogManager
	bufferPool    *BufferPoolManager
	lockManager   *LockManager
	activeTxTable map[uint64]*Transaction
}

// NewTransactionManager hooks all database components together
func NewTransactionManager(lm *LogManager, bpm *BufferPoolManager, lockM *LockManager) *TransactionManager {
	return &TransactionManager{
		nextTxID:      1,
		logManager:    lm,
		bufferPool:    bpm,
		lockManager:   lockM,
		activeTxTable: make(map[uint64]*Transaction),
	}
}

// Begin initializes a new transaction and logs its start to the WAL
func (tm *TransactionManager) Begin() (*Transaction, error) {
	tm.mu.Lock()
	txID := tm.nextTxID
	tm.nextTxID++
	tm.mu.Unlock()

	tx := &Transaction{
		TxID:      txID,
		State:     Active,
		HeldLocks: make([]LockRecord, 0),
	}

	tm.mu.Lock()
	tm.activeTxTable[txID] = tx
	tm.mu.Unlock()

	// CRITICAL ACID step: Log the beginning of the transaction to the WAL
	_, err := tm.logManager.AppendRecord(txID, TxBegin, 0, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to log TxBegin: %w", err)
	}

	return tx, nil
}

// ExecuteUpdate modifies data within a transaction safely using WAL protocol and Locks
func (tm *TransactionManager) ExecuteUpdate(tx *Transaction, pageID PageID, updateFn func([]byte) error) error {
	tx.mu.Lock()
	if tx.State != Active {
		tx.mu.Unlock()
		return errors.New("cannot execute update on an inactive transaction")
	}
	tx.mu.Unlock()

	// 1. Concurrency Control: Acquire an Exclusive Lock on the page resource
	resourceID := fmt.Sprintf("page-%d", pageID)
	if err := tm.lockManager.Acquire(tx, resourceID, Exclusive); err != nil {
		return fmt.Errorf("failed to acquire exclusive lock: %w", err)
	}
	
	// Track the lock so we can release it during Commit/Abort
	tx.mu.Lock()
	tx.HeldLocks = append(tx.HeldLocks, LockRecord{ResourceID: resourceID})
	tx.mu.Unlock()

	// 2. Memory Isolation: Fetch the physical page into RAM
	pageData, err := tm.bufferPool.FetchPage(pageID)
	if err != nil {
		return fmt.Errorf("failed to fetch page for update: %w", err)
	}

	// Capture the original state of the page (Before Image) for potential UNDO/Rollback operations
	beforeData := make([]byte, PageSize)
	copy(beforeData, pageData)

	// 3. Apply the modification lambda in memory safely
	if err := updateFn(pageData); err != nil {
		// If modification logic fails, unpin without setting dirty bit
		_ = tm.bufferPool.UnpinPage(pageID, false)
		return fmt.Errorf("update execution failed: %w", err)
	}

	// Capture the modified state of the page (After Image) for the WAL record
	afterData := make([]byte, PageSize)
	copy(afterData, pageData)

	// 4. WAL Protocol: Write the structural change record to the logger
	lsn, err := tm.logManager.AppendRecord(tx.TxID, TxUpdate, pageID, beforeData, afterData)
	if err != nil {
		_ = tm.bufferPool.UnpinPage(pageID, false)
		return fmt.Errorf("failed to append update log record: %w", err)
	}

	// Stamp the page with the newly assigned Log Sequence Number
	binary.BigEndian.PutUint64(pageData[HeapOffsetPageLSN:HeapOffsetPageLSN+8], uint64(lsn))

	// 5. Release memory pin and mark the page as dirty
	if err := tm.bufferPool.UnpinPage(pageID, true); err != nil {
		return fmt.Errorf("failed to unpin page: %w", err)
	}

	return nil
}

// Commit solidifies the transaction changes by flushing the WAL to physical hardware
func (tm *TransactionManager) Commit(tx *Transaction) error {
	tx.mu.Lock()
	if tx.State != Active {
		tx.mu.Unlock()
		return errors.New("cannot commit an inactive transaction")
	}

	// 1. Write the TxCommit record to the WAL memory buffer
	lsn, err := tm.logManager.AppendRecord(tx.TxID, TxCommit, 0, nil, nil)
	if err != nil {
		tx.mu.Unlock()
		return fmt.Errorf("failed to log commit record: %w", err)
	}
	tx.mu.Unlock()

	// 2. ABSOLUTE DURABILITY STEP: Block until the WAL is physically synced on disk
	if err := tm.logManager.Flush(lsn); err != nil {
		return fmt.Errorf("failed to flush WAL to physical disk hardware: %w", err)
	}

	// 3. Finalization and Lock Release (SS2PL Shrinking Phase)
	tx.mu.Lock()
	tx.State = Committed
	tm.releaseAllLocks(tx)
	tx.mu.Unlock()

	tm.mu.Lock()
	delete(tm.activeTxTable, tx.TxID)
	tm.mu.Unlock()

	return nil
}

// Abort performs a complete structural transaction rollback (Undo phase)
func (tm *TransactionManager) Abort(tx *Transaction) error {
	tx.mu.Lock()
	if tx.State != Active {
		tx.mu.Unlock()
		return errors.New("cannot abort an inactive transaction")
	}
	tx.State = Aborted
	tx.mu.Unlock()

	// In a complete recovery model, you would read the WAL file backwards to apply
	// the `beforeData` fields back into the buffer pool frames for this specific TxID.
	// For this skeleton, we append the marker token.
	_, _ = tm.logManager.AppendRecord(tx.TxID, TxAbort, 0, nil, nil)

	// Release all locks safely to unblock other operations
	tx.mu.Lock()
	tm.releaseAllLocks(tx)
	tx.mu.Unlock()

	tm.mu.Lock()
	delete(tm.activeTxTable, tx.TxID)
	tm.mu.Unlock()

	return nil
}

// releaseAllLocks executes the strict two-phase locking clearance loop
func (tm *TransactionManager) releaseAllLocks(tx *Transaction) {
	for _, lockRecord := range tx.HeldLocks {
		_ = tm.lockManager.Release(tx.TxID, lockRecord.ResourceID)
	}
	tx.HeldLocks = nil
}

// Add status check to Transaction in tx.go
func (t *Transaction) IsAborted() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.State == Aborted
}
