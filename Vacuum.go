package main

import (
	"encoding/binary"
)

// CompactPage defragments a single 4KB slotted page in place.
// It moves all active data payloads to the very end of the page and unifies free space.
func CompactPage(page []byte) error {
	slotCount := binary.BigEndian.Uint16(page[HeapOffsetSlotCount : HeapOffsetSlotCount+2])
	if slotCount == 0 {
		// Empty page; simply reset the free space pointer to the end of the page
		binary.BigEndian.PutUint16(page[HeapOffsetFreeSpace:HeapOffsetFreeSpace+2], uint16(PageSize))
		return nil
	}

	// 1. Create a temporary buffer to re-pack active row data safely
	tempDataBuf := make([]byte, PageSize)
	tempWritePtr := uint16(PageSize)

	// 2. Loop through all slots from first to last
	for slotID := uint16(0); slotID < slotCount; slotID++ {
		slotOffset := SizeHeader + (int(slotID) * SizeSlot)
		dataOffset := binary.BigEndian.Uint16(page[slotOffset : slotOffset+2])
		dataLength := binary.BigEndian.Uint16(page[slotOffset+2 : slotOffset+4])

		// Skip tombstones (deleted rows)
		if dataOffset == 0 && dataLength == 0 {
			continue
		}

		// Calculate new backward position in our temporary packing buffer
		tempWritePtr -= dataLength
		
		// Copy raw bytes into the temporary buffer slot
		copy(tempDataBuf[tempWritePtr:tempWritePtr+dataLength], page[dataOffset:dataOffset+dataLength])

		// Rewrite the slot's descriptor entry in the real page to point to its new offset location
		binary.BigEndian.PutUint16(page[slotOffset:slotOffset+2], tempWritePtr)
	}

	// 3. Clear out old fragmented row data region safely from the target page bounds
	currentHeaderEnd := uint16(SizeHeader + (int(slotCount) * SizeSlot))
	copy(page[currentHeaderEnd:], make([]byte, PageSize-int(currentHeaderEnd)))

	// 4. Flush the re-packed data payloads back into the real page frame
	if tempWritePtr < uint16(PageSize) {
		copy(page[tempWritePtr:], tempDataBuf[tempWritePtr:])
	}

	// 5. Update the page's master free space pointer header metric
	binary.BigEndian.PutUint16(page[HeapOffsetFreeSpace:HeapOffsetFreeSpace+2], tempWritePtr)
	return nil
}
