package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
)

// OpenAndRecoverWAL opens the WAL file, scans it to validate records, 
// trims any corrupted trailing bytes from a crash, and returns the next valid LSN.
func OpenAndRecoverWAL(walPath string) (*os.File, LSN, error) {
	// Open with RDWR (Read/Write) without append first, so we can seek and truncate if needed
	file, err := os.OpenFile(walPath, os.O_RDWR|os.O_CREATE, 0666)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to open WAL: %w", err)
	}

	var lastValidLSN LSN = 0
	var validFileSize int64 = 0

	headerBuf := make([]byte, LogHeaderSize)
	lengthBuf := make([]byte, 8)

	for {
		// 1. Attempt to read the fixed 25-byte header
		_, err := io.ReadFull(file, headerBuf)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				// File ended cleanly or mid-header; stop processing
				break
			}
			file.Close()
			return nil, 0, fmt.Errorf("error reading WAL header: %w", err)
		}

		// Parse basic header data
		currentLSN := LSN(binary.BigEndian.Uint64(headerBuf[0:8]))
		logType := LogType(headerBuf[16])

		// 2. If it is an update log, handle variable length data payloads safely
		if logType == TxUpdate {
			_, err := io.ReadFull(file, lengthBuf)
			if err != nil {
				// Crash happened mid-write of the payload length indicator
				break
			}

			beforeLen := binary.BigEndian.Uint32(lengthBuf[0:4])
			afterLen := binary.BigEndian.Uint32(lengthBuf[4:8])
			totalPayloadBytes := int64(beforeLen + afterLen)

			// Fast-forward past payload to verify it exists entirely in the file
			currentPos, _ := file.Seek(0, io.SeekCurrent)
			fileInfo, _ := file.Stat()
			
			if currentPos+totalPayloadBytes > fileInfo.Size() {
				// Crash happened mid-write of the data payloads; file is truncated here
				break
			}

			// Advance the file pointer past the validated data payloads
			_, err = file.Seek(totalPayloadBytes, io.SeekCurrent)
			if err != nil {
				file.Close()
				return nil, 0, err
			}
		}

		// If we reached this point, the entire log record is structurally valid on disk
		lastValidLSN = currentLSN
		validFileSize, _ = file.Seek(0, io.SeekCurrent)
	}

	// 3. CRITICAL DATA INTEGRITY STEP: Truncate crash-corrupted trailing bytes
	// This removes half-written records so future appends don't corrupt the file layout.
	if err := file.Truncate(validFileSize); err != nil {
		file.Close()
		return nil, 0, fmt.Errorf("failed to truncate corrupted WAL tail: %w", err)
	}

	// 4. Force the truncation to disk hardware
	if err := file.Sync(); err != nil {
		file.Close()
		return nil, 0, err
	}

	// 5. Reposition the file pointer to the very end so future writes append correctly
	_, err = file.Seek(0, io.SeekEnd)
	if err != nil {
		file.Close()
		return nil, 0, err
	}

	// Next LSN to assign is the last valid LSN + 1 (or 1 if the file was empty)
	nextLSN := lastValidLSN + 1
	if lastValidLSN == 0 {
		nextLSN = 1
	}

	return file, nextLSN, nil
}
