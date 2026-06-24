package main

import (
	"encoding/binary"
	"errors"
)

// Upgraded 28-byte header layout specifically for Table Data Pages (Heap Pages)
const (
	HeapOffsetPageLSN   = 0  // 0-8:   PageLSN (8B)
	HeapOffsetNextPage  = 8  // 8-16:  NextPageID (8B) -> Pointer to next page in table
	HeapOffsetPrevPage  = 16 // 16-24: PrevPageID (8B) -> Pointer to previous page in table
	HeapOffsetSlotCount = 24 // 24-26: SlotCount (2B)
	HeapOffsetFreeSpace = 26 // 26-28: FreeSpacePtr (2B)
	SizeHeader          = 28 // Total header size
	SizeSlot            = 4
)

// InitSlottedPage updated to use the new Heap-prefixed constants
func InitSlottedPage(page []byte) {
	// Clear the page buffer
	copy(page, make([]byte, PageSize))
	
	// Set initial free space pointer to the very end of the 4KB page
	binary.BigEndian.PutUint16(page[HeapOffsetFreeSpace:HeapOffsetFreeSpace+2], uint16(PageSize))
	binary.BigEndian.PutUint16(page[HeapOffsetSlotCount:HeapOffsetSlotCount+2], 0)
	binary.BigEndian.PutUint64(page[HeapOffsetPageLSN:HeapOffsetPageLSN+8], 0)
	binary.BigEndian.PutUint64(page[HeapOffsetNextPage:HeapOffsetNextPage+8], 0) // 0 means no next page
	binary.BigEndian.PutUint64(page[HeapOffsetPrevPage:HeapOffsetPrevPage+8], 0) // 0 means no prev page
}

func InitIndexPage(page []byte, isLeaf bool) {
	// Wipe page with blank bytes first
	copy(page, make([]byte, PageSize))
	
	// Mark type boundary explicitly
	if isLeaf {
		page[OffsetNodeType] = NodeLeaf
	} else {
		page[OffsetNodeType] = NodeInternal
	}
	
	// Initialize key counter to 0
	binary.BigEndian.PutUint16(page[OffsetKeyCount:OffsetKeyCount+2], 0)
}

func InsertTuple(page []byte, data []byte) (uint16, error) {
	slotCount := binary.BigEndian.Uint16(page[HeapOffsetSlotCount : HeapOffsetSlotCount+2])
	freeSpace := binary.BigEndian.Uint16(page[HeapOffsetFreeSpace : HeapOffsetFreeSpace+2])

	neededSpace := uint16(SizeSlot + len(data))
	currentHeaderEnd := uint16(SizeHeader + (int(slotCount) * SizeSlot))

	if currentHeaderEnd+neededSpace > freeSpace {
		return 0, errors.New("out of space on this page")
	}

	newFreeSpace := freeSpace - uint16(len(data))
	copy(page[newFreeSpace:freeSpace], data)

	slotOffset := SizeHeader + (int(slotCount) * SizeSlot)
	binary.BigEndian.PutUint16(page[slotOffset:slotOffset+2], newFreeSpace)
	binary.BigEndian.PutUint16(page[slotOffset+2:slotOffset+4], uint16(len(data)))

	slotCount++
	binary.BigEndian.PutUint16(page[HeapOffsetSlotCount:HeapOffsetSlotCount+2], slotCount)
	binary.BigEndian.PutUint16(page[HeapOffsetFreeSpace:HeapOffsetFreeSpace+2], newFreeSpace)

	return slotCount - 1, nil
}

// DeleteTuple marks a specific slot as empty/deleted by zeroing its entry in the header.
func DeleteTuple(page []byte, slotID uint16) error {
	slotCount := binary.BigEndian.Uint16(page[HeapOffsetSlotCount : HeapOffsetSlotCount+2])
	if slotID >= slotCount {
		return errors.New("slot ID out of range")
	}

	// Locate the 4-byte slot descriptor entry (2B offset + 2B length)
	slotOffset := SizeHeader + (int(slotID) * SizeSlot)

	// CRITICAL STEP: Write zero to both offset and length to signify a deleted tuple
	binary.BigEndian.PutUint16(page[slotOffset:slotOffset+2], 0)
	binary.BigEndian.PutUint16(page[slotOffset+2:slotOffset+4], 0)

	return nil
}

// UpdateTupleInPlace replaces the raw data of an existing slot if space permits.
func UpdateTupleInPlace(page []byte, slotID uint16, newData []byte) error {
	slotOffset := SizeHeader + (int(slotID) * SizeSlot)
	dataOffset := binary.BigEndian.Uint16(page[slotOffset : slotOffset+2])
	dataLength := binary.BigEndian.Uint16(page[slotOffset+2 : slotOffset+4])

	if dataOffset == 0 && dataLength == 0 {
		return errors.New("cannot update a deleted tuple")
	}

	// For absolute safety, we check if the new payload size matches the old payload size.
	// If it matches exactly, we can perform a safe overwriting seek.
	if len(newData) == int(dataLength) {
		copy(page[dataOffset:dataOffset+dataLength], newData)
		return nil
	}

	return errors.New("size mismatch: out-of-place move required")
}

func GetTuple(page []byte, slotID uint16) ([]byte, error) {
	slotCount := binary.BigEndian.Uint16(page[HeapOffsetSlotCount : HeapOffsetSlotCount+2])
	if slotID >= slotCount {
		return nil, errors.New("slot ID out of range")
	}

	slotOffset := SizeHeader + (int(slotID) * SizeSlot)
	dataOffset := binary.BigEndian.Uint16(page[slotOffset : slotOffset+2])
	dataLength := binary.BigEndian.Uint16(page[slotOffset+2 : slotOffset+4])

	if dataOffset == 0 && dataLength == 0 {
		return nil, errors.New("tuple was deleted")
	}

	tupleData := make([]byte, dataLength)
	copy(tupleData, page[dataOffset:dataOffset+dataLength])
	return tupleData, nil
}
