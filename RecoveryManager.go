package main

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
)

// RecoveryManager controls the 3-phase ARIES recovery process on startup
type RecoveryManager struct {
	walPath       string
	diskManager   *DiskManager
	bufferPool    *BufferPoolManager
	
	// Transaction Table: TxID -> Last LSN written by this Tx
	txTable       map[uint64]LSN
}

func NewRecoveryManager(walPath string, dm *DiskManager, bpm *BufferPoolManager) *RecoveryManager {
	return &RecoveryManager{
		walPath:     walPath,
		diskManager: dm,
		bufferPool:  bpm,
		txTable:     make(map[uint64]LSN),
	}
}

// RunRecovery executes Analysis, Redo, and Undo phases
func (rm *RecoveryManager) RunRecovery() error {
	file, err := os.OpenFile(rm.walPath, os.O_RDONLY, 0666)
	if err != nil {
		return fmt.Errorf("recovery failed to open WAL: %w", err)
	}
	defer file.Close()

	fmt.Println("Starting ARIES Recovery...")
	
	// 1. PHASE 1: ANALYSIS
	fmt.Println("Executing Analysis Phase...")
	if err := rm.phaseAnalysis(file); err != nil {
		return fmt.Errorf("analysis phase failed: %w", err)
	}

	// 2. PHASE 2: REDO
	fmt.Println("Executing Redo Phase...")
	if err := rm.phaseRedo(file); err != nil {
		return fmt.Errorf("redo phase failed: %w", err)
	}

	// 3. PHASE 3: UNDO (The Reverse Scan)
	fmt.Println("Executing Undo Phase...")
	if err := rm.phaseUndo(file); err != nil {
		return fmt.Errorf("undo phase failed: %w", err)
	}

	// Flush everything to disk to establish a clean checkpoint post-recovery
	if err := rm.bufferPool.FlushAllPages(); err != nil {
		return fmt.Errorf("failed to flush recovered state to disk: %w", err)
	}

	fmt.Println("Database recovered successfully!")
	return nil
}

// phaseAnalysis scans forward to build the transaction table
func (rm *RecoveryManager) phaseAnalysis(file *os.File) error {
	_, _ = file.Seek(0, io.SeekStart)
	headerBuf := make([]byte, LogHeaderSize)
	lengthBuf := make([]byte, 8)

	for {
		_, err := io.ReadFull(file, headerBuf)
		if err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				break
			}
			return err
		}

		currentLSN := LSN(binary.BigEndian.Uint64(headerBuf[0:8]))
		txID := binary.BigEndian.Uint64(headerBuf[8:16])
		logType := LogType(headerBuf[24])

		// Keep track of the most recent active transaction state
		if logType == TxBegin {
			rm.txTable[txID] = currentLSN
		} else if logType == TxUpdate {
			rm.txTable[txID] = currentLSN
			
			// Skip payloads during analysis
			_, _ = io.ReadFull(file, lengthBuf)
			beforeLen := binary.BigEndian.Uint32(lengthBuf[0:4])
			afterLen := binary.BigEndian.Uint32(lengthBuf[4:8])
			_, _ = file.Seek(int64(beforeLen+afterLen), io.SeekCurrent)
		} else if logType == TxCommit || logType == TxAbort {
			// Transaction completed; remove from active list
			delete(rm.txTable, txID)
		}
	}
	return nil
}

// phaseRedo repeats history, replaying changes forward to disk
func (rm *RecoveryManager) phaseRedo(file *os.File) error {
	_, _ = file.Seek(0, io.SeekStart)
	headerBuf := make([]byte, LogHeaderSize)
	lengthBuf := make([]byte, 8)

	for {
		_, err := io.ReadFull(file, headerBuf)
		if err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				break
			}
			return err
		}

		currentLSN := LSN(binary.BigEndian.Uint64(headerBuf[0:8]))
		logType := LogType(headerBuf[24])
		pageID := PageID(binary.BigEndian.Uint64(headerBuf[25:33]))

		if logType == TxUpdate {
			_, _ = io.ReadFull(file, lengthBuf)
			beforeLen := binary.BigEndian.Uint32(lengthBuf[0:4])
			afterLen := binary.BigEndian.Uint32(lengthBuf[4:8])

			// Read payloads
			beforeData := make([]byte, beforeLen)
			afterData := make([]byte, afterLen)
			_, _ = io.ReadFull(file, beforeData)
			_, _ = io.ReadFull(file, afterData)

			page, err := rm.bufferPool.FetchPage(pageID)
			if err != nil {
			    return err
			}
			
			// Since both Heap pages and Index pages place their LSN at byte 0, 
			// reading from 0:8 is universally safe. We can use HeapOffsetPageLSN explicitly here:
			pageLSN := LSN(binary.BigEndian.Uint64(page[HeapOffsetPageLSN : HeapOffsetPageLSN+8]))
			
			if pageLSN < currentLSN {
			    copy(page, afterData) 
			    
			    // Stamp the replayed LSN back to byte 0 safely
			    binary.BigEndian.PutUint64(page[HeapOffsetPageLSN:HeapOffsetPageLSN+8], uint64(currentLSN))
			    _ = rm.bufferPool.UnpinPage(pageID, true) 
			} else {
			    _ = rm.bufferPool.UnpinPage(pageID, false)
			}
		}
	}
	return nil
}

// phaseUndo SCANS BACKWARD (Reverse Logic) to roll back losers
func (rm *RecoveryManager) phaseUndo(file *os.File) error {
	// To scan backward cleanly, we use a Max-Heap or simple tracking pool of LSNs 
	// that need to be undone, initializing it with the last LSNs of active loser transactions.
	undoList := make(map[LSN]bool)
	for _, lsn := range rm.txTable {
		undoList[lsn] = true
	}

	headerBuf := make([]byte, LogHeaderSize)
	lengthBuf := make([]byte, 8)

	// Keep looping backwards until all uncommitted modifications are reversed
	for len(undoList) > 0 {
		// Find the highest LSN currently in our map to reverse actions in precise chronological order
		var maxLSN LSN = 0
		for lsn := range undoList {
			if lsn > maxLSN {
				maxLSN = lsn
			}
		}

		// Calculate record offset location. In a true engine, your LogManager provides an LSN-to-FileOffset index.
		// For this pure standard library skeleton, we scan to locate it.
		offset, err := rm.findRecordOffset(file, maxLSN)
		if err != nil {
			return err
		}

		// Read the target record
		_, _ = file.Seek(offset, io.SeekStart)
		_, _ = io.ReadFull(file, headerBuf)

		txID := binary.BigEndian.Uint64(headerBuf[8:16])
		prevLSN := LSN(binary.BigEndian.Uint64(headerBuf[16:24]))
		logType := LogType(headerBuf[24])
		pageID := PageID(binary.BigEndian.Uint64(headerBuf[25:33]))

		// Suppress compiler errors for fields read to advance the file stream
		_ = txID

		if logType == TxUpdate {
			_, _ = io.ReadFull(file, lengthBuf)
			beforeLen := binary.BigEndian.Uint32(lengthBuf[0:4])
			afterLen := binary.BigEndian.Uint32(lengthBuf[4:8])

			beforeData := make([]byte, beforeLen)
			_, _ = io.ReadFull(file, beforeData)

			// Skip past the afterData payload on disk since undo only restores beforeData
    		_, _ = file.Seek(int64(afterLen), io.SeekCurrent)

			// Fetch the damaged page
			page, err := rm.bufferPool.FetchPage(pageID)
			if err != nil {
				return err
			}

			// REVERSE OPERATION: Reapply the state of the page BEFORE this transaction touched it
			copy(page, beforeData)
			
			// We do not change the page LSN back to a lower number. We stamp it with a special 
			// token or keep the operation trackable, signaling this block has been processed by Undo.
			_ = rm.bufferPool.UnpinPage(pageID, true)
		}

		// Remove current LSN from processing pool
		delete(undoList, maxLSN)

		// If this transaction has a previous action log record, add it to the pool to trace back further
		if prevLSN > 0 {
			undoList[prevLSN] = true
		}
	}

	return nil
}

// Helper to look up file offset positions by LSN sequentially
func (rm *RecoveryManager) findRecordOffset(file *os.File, targetLSN LSN) (int64, error) {
	_, _ = file.Seek(0, io.SeekStart)
	buf := make([]byte, 8)
	lengthBuf := make([]byte, 8)
	
	for {
		pos, _ := file.Seek(0, io.SeekCurrent)
		_, err := io.ReadFull(file, buf)
		if err != nil {
			return 0, fmt.Errorf("LSN %d not found in WAL", targetLSN)
		}
		
		currentLSN := LSN(binary.BigEndian.Uint64(buf))
		if currentLSN == targetLSN {
			return pos, nil
		}
		
		// Skip past header and payload
		_, _ = file.Seek(pos+24, io.SeekStart) // Jump to logType location
		logTypeBuf := make([]byte, 1)
		_, _ = io.ReadFull(file, logTypeBuf)
		
		_, _ = file.Seek(8, io.SeekCurrent) // Skip pageID
		
		if LogType(logTypeBuf[0]) == TxUpdate {
			_, _ = io.ReadFull(file, lengthBuf)
			bLen := binary.BigEndian.Uint32(lengthBuf[0:4])
			aLen := binary.BigEndian.Uint32(lengthBuf[4:8])
			_, _ = file.Seek(int64(bLen+aLen), io.SeekCurrent)
		}
	}
}
