package main

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Node type identifier tokens
const (
	NodeInternal uint8 = 1
	NodeLeaf     uint8 = 2
)

// Binary layout offsets for B+ Tree Pages
const (
	OffsetPageLSN   = 0  // 0-8: Page LSN for WAL validation
	OffsetNodeType  = 8  // 8: Identifies Internal vs Leaf node
	OffsetKeyCount  = 9  // 9-11: Number of keys inside this node
	OffsetNextPage  = 11 // 11-19: Only used by Leaf Nodes to point to the next sibling page
	OffsetTreeStart = 19 // 19+: Point where keys and pointers begin
)

// For this implementation, we will assume 8-byte integer keys (uint64) 
// and 8-byte PageIDs (uint64) as pointers.
const (
	SizeKey     = 8
	SizePointer = 8
)

// BPlusTreeIndex coordinates traversals over disk-backed node pages
type BPlusTreeIndex struct {
	bpm         *BufferPoolManager
	txManager   *TransactionManager
	rootPageID  PageID
}

// NewBPlusTreeIndex creates an index tracking framework
func NewBPlusTreeIndex(root PageID, bpm *BufferPoolManager, tm *TransactionManager) *BPlusTreeIndex {
	return &BPlusTreeIndex{
		bpm:        bpm,
		txManager:  tm,
		rootPageID: root,
	}
}

// Search traverses internal pages down to a leaf page to look up a key's record location.
func (tree *BPlusTreeIndex) Search(tx *Transaction, key uint64) (PageID, uint16, error) {
	// 1. Fetch and read the root page layout
	currentPageID := tree.rootPageID
	
	for {
		pageBytes, err := tree.bpm.FetchPage(currentPageID)
		if err != nil {
			return 0, 0, err
		}

		nodeType := pageBytes[OffsetNodeType]
		keyCount := binary.BigEndian.Uint16(pageBytes[OffsetKeyCount : OffsetKeyCount+2])

		// CASE 1: We found a Leaf Node. Scan its items for the exact match.
		if nodeType == NodeLeaf {
			offset := OffsetTreeStart
			for i := uint16(0); i < keyCount; i++ {
				currentKey := binary.BigEndian.Uint64(pageBytes[offset : offset+SizeKey])
				if currentKey == key {
					// Extract payload pointer details stored immediately after the key
					targetPageID := PageID(binary.BigEndian.Uint64(pageBytes[offset+SizeKey : offset+SizeKey+8]))
					targetSlotID := binary.BigEndian.Uint16(pageBytes[offset+SizeKey+8 : offset+SizeKey+10])
					
					_ = tree.bpm.UnpinPage(currentPageID, false)
					return targetPageID, targetSlotID, nil
				}
				// Advance past: Key (8B) + PageID Payload (8B) + SlotID Payload (2B) = 18B
				offset += (SizeKey + SizePointer + 2)
			}
			
			_ = tree.bpm.UnpinPage(currentPageID, false)
			return 0, 0, errors.New("key not found in index")
		}

		// CASE 2: We are on an Internal Node. Route to the correct child node.
		nextChildPageID := PageID(0)
		offset := OffsetTreeStart
		
		// Internal Node layout: [ChildPageID_0] [Key_0] [ChildPageID_1] [Key_1] ...
		for i := uint16(0); i < keyCount; i++ {
			childPageID := PageID(binary.BigEndian.Uint64(pageBytes[offset : offset+SizePointer]))
			currentKey := binary.BigEndian.Uint64(pageBytes[offset+SizePointer : offset+SizePointer+SizeKey])
			
			if key < currentKey {
				nextChildPageID = childPageID
				break
			}
			offset += (SizePointer + SizeKey)
		}
		
		// If the key is larger than all keys in this node, route to the final trailing child pointer
		if nextChildPageID == 0 {
			nextChildPageID = PageID(binary.BigEndian.Uint64(pageBytes[offset : offset+SizePointer]))
		}

		// Safe memory descent: unpin the current node before dropping to the next layer
		_ = tree.bpm.UnpinPage(currentPageID, false)
		currentPageID = nextChildPageID
	}
}

// Insert adds a new key-value reference pointer map to the index
func (tree *BPlusTreeIndex) Insert(tx *Transaction, key uint64, valuePage PageID, valueSlot uint16) error {
	// A true production node insertion requires implementing a structural page split logic 
	// when a 4KB block fills up. For this system blueprint, we demonstrate how data is 
	// written cleanly inside an available leaf frame using the Transaction Manager.
	
	// Locate leaf target path
	leafPageID, err := tree.findLeafPageID(key)
	if err != nil {
		return err
	}

	// Update page safely inside transaction bounds to generate necessary WAL entries
	err = tree.txManager.ExecuteUpdate(tx, leafPageID, func(pageBytes []byte) error {
		nodeType := pageBytes[OffsetNodeType]
		if nodeType != NodeLeaf {
			return errors.New("targeted non-leaf page for insert execution")
		}

		keyCount := binary.BigEndian.Uint16(pageBytes[OffsetKeyCount : OffsetKeyCount+2])
		
		// Check space constraints (Max capacity for 18-byte leaf elements inside 4KB bounds)
		maxLeafElements := uint16((PageSize - OffsetTreeStart) / (SizeKey + SizePointer + 2))
		if keyCount >= maxLeafElements {
			return errors.New("leaf page full (structural split execution sequence triggered)")
		}

		// Compute pointer insertion offset location at the end of current key stack
		insertOffset := OffsetTreeStart + (int(keyCount) * (SizeKey + SizePointer + 2))
		
		// Serialize Key + Value Tuple Metadata directly into page frame
		binary.BigEndian.PutUint64(pageBytes[insertOffset:insertOffset+SizeKey], key)
		binary.BigEndian.PutUint64(pageBytes[insertOffset+SizeKey:insertOffset+SizeKey+8], uint64(valuePage))
		binary.BigEndian.PutUint16(pageBytes[insertOffset+SizeKey+8:insertOffset+SizeKey+10], valueSlot)

		// Increment item density metrics inside page headers
		keyCount++
		binary.BigEndian.PutUint16(pageBytes[OffsetKeyCount:OffsetKeyCount+2], keyCount)
		return nil
	})

	return err
}

// Helper tracing routine to find target leaf paths without lock/transaction binding
func (tree *BPlusTreeIndex) findLeafPageID(key uint64) (PageID, error) {
	currentPageID := tree.rootPageID
	for {
		pageBytes, err := tree.bpm.FetchPage(currentPageID)
		if err != nil {
			return 0, err
		}
		nodeType := pageBytes[OffsetNodeType]
		if nodeType == NodeLeaf {
			_ = tree.bpm.UnpinPage(currentPageID, false)
			return currentPageID, nil
		}
		
		// Read routing pointers
		keyCount := binary.BigEndian.Uint16(pageBytes[OffsetKeyCount : OffsetKeyCount+2])
		nextChildPageID := PageID(0)
		offset := OffsetTreeStart
		
		for i := uint16(0); i < keyCount; i++ {
			childPageID := PageID(binary.BigEndian.Uint64(pageBytes[offset : offset+SizePointer]))
			currentKey := binary.BigEndian.Uint64(pageBytes[offset+SizePointer : offset+SizePointer+SizeKey])
			if key < currentKey {
				nextChildPageID = childPageID
				break
			}
			offset += (SizePointer + SizeKey)
		}
		if nextChildPageID == 0 {
			nextChildPageID = PageID(binary.BigEndian.Uint64(pageBytes[offset : offset+SizePointer]))
		}
		
		_ = tree.bpm.UnpinPage(currentPageID, false)
		currentPageID = nextChildPageID
	}
}

// Remove deletes a key mapping entry from a leaf node page
func (tree *BPlusTreeIndex) Remove(tx *Transaction, key uint64) error {
	leafPageID, err := tree.findLeafPageID(key)
	if err != nil {
		return err
	}

	return tree.txManager.ExecuteUpdate(tx, leafPageID, func(pageBytes []byte) error {
		keyCount := binary.BigEndian.Uint16(pageBytes[OffsetKeyCount : OffsetKeyCount+2])
		offset := OffsetTreeStart
		elementSize := SizeKey + SizePointer + 2 // 18 bytes per leaf entry
		foundIdx := -1

		// 1. Locate the entry index to delete
		for i := uint16(0); i < keyCount; i++ {
			currentKey := binary.BigEndian.Uint64(pageBytes[offset : offset+SizeKey])
			if currentKey == key {
				foundIdx = int(i)
				break
			}
			offset += elementSize
		}

		if foundIdx == -1 {
			return fmt.Errorf("key %d not found in B+ Tree leaf index", key)
		}

		// 2. Shift all subsequent elements forward to fill the slot gap cleanly
		targetOffset := OffsetTreeStart + (foundIdx * elementSize)
		nextOffset := targetOffset + elementSize
		remainingBytes := OffsetTreeStart + (int(keyCount) * elementSize) - nextOffset

		if remainingBytes > 0 {
			copy(pageBytes[targetOffset:targetOffset+remainingBytes], pageBytes[nextOffset:nextOffset+remainingBytes])
		}

		// 3. Decrement structural density counters
		keyCount--
		binary.BigEndian.PutUint16(pageBytes[OffsetKeyCount:OffsetKeyCount+2], keyCount)
		return nil
	})
}

