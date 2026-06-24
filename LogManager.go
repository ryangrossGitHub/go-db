package main

import (
	"encoding/binary"
	"fmt"
	"os"
	"sync"
)

// LogType identifies what kind of action is recorded in the log entry
type LogType uint8

const (
	TxBegin    LogType = 1
	TxCommit   LogType = 2
	TxAbort    LogType = 3
	TxUpdate   LogType = 4 // Represents a structural update to a page
)

// LSN (Log Sequence Number) is a unique, monotonically increasing ID for every log record
type LSN uint64

// Upgraded 33-byte header layout:
// 0-8: Current LSN (8B) | 8-16: TxID (8B) | 16-24: PrevLSN (8B) | 24: LogType (1B) | 25-33: PageID (8B)
const LogHeaderSize = 33

type LogRecord struct {
	LSN        LSN
	TxID       uint64
	Type       LogType
	PageID     PageID
	BeforeData []byte // State of data BEFORE change (used for UNDO / Rollback)
	AfterData  []byte // State of data AFTER change (used for REDO / Recovery)
}

// LogManager controls the sequential writing of the write-ahead log file
type LogManager struct {
	mu         sync.Mutex
	logFile    *os.File
	nextLSN    LSN
	flushedLSN LSN
}

// NewLogManager creates or opens the append-only WAL file
func NewLogManager(walPath string) (*LogManager, error) {
	// Call our recovery scanner to clean and prepare the file safely
	file, nextLSN, err := OpenAndRecoverWAL(walPath)
	if err != nil {
		return nil, fmt.Errorf("WAL recovery initialization failed: %w", err)
	}

	return &LogManager{
		logFile:    file,
		nextLSN:    nextLSN,
		flushedLSN: nextLSN - 1, // Everything currently in the file is flushed
	}, nil
}

// AppendRecord writes a transaction event into the log buffer memory
func (lm *LogManager) AppendRecord(txID uint64, logType LogType, pageID PageID, before []byte, after []byte) (LSN, error) {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	currentLSN := lm.nextLSN
	lm.nextLSN++

	// 1. Serialize the fixed header
	header := make([]byte, LogHeaderSize)
	binary.BigEndian.PutUint64(header[0:8], uint64(currentLSN))
	binary.BigEndian.PutUint64(header[8:16], txID)
	header[16] = uint8(logType)
	binary.BigEndian.PutUint64(header[17:25], uint64(pageID))

	// 2. Write header to file
	if _, err := lm.logFile.Write(header); err != nil {
		return 0, fmt.Errorf("failed writing WAL header: %w", err)
	}

	// 3. For update logs, serialize payload lengths and data payloads
	if logType == TxUpdate {
		lengths := make([]byte, 8)
		binary.BigEndian.PutUint32(lengths[0:4], uint32(len(before)))
		binary.BigEndian.PutUint32(lengths[4:8], uint32(len(after)))
		
		if _, err := lm.logFile.Write(lengths); err != nil {
			return 0, err
		}
		if _, err := lm.logFile.Write(before); err != nil {
			return 0, err
		}
		if _, err := lm.logFile.Write(after); err != nil {
			return 0, err
		}
	}

	return currentLSN, nil
}

// Flush forces all appended log records to safely hit physical disk hardware
func (lm *LogManager) Flush(targetLSN LSN) error {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	// If the requested LSN is already safely flushed, skip expensive sync
	if targetLSN <= lm.flushedLSN {
		return nil
	}

	// CRITICAL ACID BOUNDARY: Flush OS cache to hard drive/SSD hardware
	if err := lm.logFile.Sync(); err != nil {
		return fmt.Errorf("failed to sync WAL to disk: %w", err)
	}

	lm.flushedLSN = targetLSN
	return nil
}

// Close gracefully flushes and closes the WAL file handle
func (lm *LogManager) Close() error {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	
	if err := lm.logFile.Sync(); err != nil {
		return err
	}
	return lm.logFile.Close()
}