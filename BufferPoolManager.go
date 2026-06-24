package main

import (
	"errors"
	"fmt"
	"sync"
)


// FrameID represents an index inside the in-memory buffer pool array
type FrameID uint32

// Descriptor holds metadata for a physical page currently cached in a frame
type Descriptor struct {
	pageID   PageID
	pinCount uint32
	isDirty  bool
	refBit   bool // Used by the Clock Eviction Algorithm
}

// BufferPoolManager manages the caching of pages in memory
type BufferPoolManager struct {
	mu          sync.Mutex
	diskManager *DiskManager
	poolSize    int	// RAM size. 524288 will allocate 2GB of RAM (524288 * 4096 bytes) 

	// Storage arrays
	frames      [][]byte       // The actual 4KB memory slots [poolSize][PageSize]
	descriptors []Descriptor   // Metadata for each frame [poolSize]
	pageTable   map[PageID]FrameID // Fast lookup from PageID -> FrameID

	// Clock Eviction Pointer
	clockHand FrameID
}

// NewBufferPoolManager initializes the memory pool
func NewBufferPoolManager(poolSize int, dm *DiskManager) *BufferPoolManager {
	frames := make([][]byte, poolSize)
	for i := range frames {
		frames[i] = make([]byte, PageSize)
	}

	return &BufferPoolManager{
		diskManager: dm,
		poolSize:    poolSize,
		frames:      frames,
		descriptors: make([]Descriptor, poolSize),
		pageTable:   make(map[PageID]FrameID),
		clockHand:   0,
	}
}

// FetchPage retrieves a page. It checks the memory cache first, or loads it from disk.
func (bpm *BufferPoolManager) FetchPage(pageID PageID) ([]byte, error) {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()

	// 1. Check if the page is already cached in memory
	if frameID, exists := bpm.pageTable[pageID]; exists {
		bpm.descriptors[frameID].pinCount++
		bpm.descriptors[frameID].refBit = true
		return bpm.frames[frameID], nil
	}

	// 2. Find an available frame (either empty or via eviction)
	frameID, err := bpm.getVictimFrame()
	if err != nil {
		return nil, fmt.Errorf("buffer pool full: %w", err)
	}

	desc := &bpm.descriptors[frameID]

	// 3. If the victim frame contains an old dirty page, write it to disk first
	if desc.pinCount == 0 && desc.isDirty {
		if err := bpm.diskManager.WritePage(desc.pageID, bpm.frames[frameID]); err != nil {
			return nil, fmt.Errorf("failed to flush dirty page %d during eviction: %w", desc.pageID, err)
		}
		desc.isDirty = false
	}

	// 4. Update the page table mappings
	delete(bpm.pageTable, desc.pageID)
	bpm.pageTable[pageID] = frameID

	// 5. Read the new page data from disk into the frame
	if err := bpm.diskManager.ReadPage(pageID, bpm.frames[frameID]); err != nil {
		return nil, fmt.Errorf("failed to read page %d from disk: %w", pageID, err)
	}

	// 6. Reset descriptor metadata for the new page
	desc.pageID = pageID
	desc.pinCount = 1
	desc.isDirty = false
	desc.refBit = true

	return bpm.frames[frameID], nil
}

// UnpinPage releases a page when a query is done with it. 
// Set isDirty to true if your query modified the page data.
func (bpm *BufferPoolManager) UnpinPage(pageID PageID, isDirty bool) error {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()

	frameID, exists := bpm.pageTable[pageID]
	if !exists {
		return errors.New("page not found in buffer pool")
	}

	desc := &bpm.descriptors[frameID]
	if desc.pinCount == 0 {
		return errors.New("cannot unpin a page with 0 pins")
	}

	desc.pinCount--
	if isDirty {
		desc.isDirty = true
	}

	return nil
}

// FlushPage forces a specific page to write to disk if it is dirty
func (bpm *BufferPoolManager) FlushPage(pageID PageID) error {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()

	frameID, exists := bpm.pageTable[pageID]
	if !exists {
		return nil // Page isn't in memory, nothing to flush
	}

	desc := &bpm.descriptors[frameID]
	if desc.isDirty {
		if err := bpm.diskManager.WritePage(desc.pageID, bpm.frames[frameID]); err != nil {
			return err
		}
		desc.isDirty = false
	}
	return nil
}

// FlushAllPages flushes all dirty pages to disk (useful during safe shutdowns)
func (bpm *BufferPoolManager) FlushAllPages() error {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()

	for frameID := range bpm.descriptors {
		desc := &bpm.descriptors[frameID]
		if desc.isDirty {
			if err := bpm.diskManager.WritePage(desc.pageID, bpm.frames[frameID]); err != nil {
				return err
			}
			desc.isDirty = false
		}
	}
	return nil
}

// getVictimFrame executes the Clock Eviction policy to find a free or unpinned frame
func (bpm *BufferPoolManager) getVictimFrame() (FrameID, error) {
	// First pass: look for completely unallocated/empty slots
	for i := 0; i < bpm.poolSize; i++ {
		// If a frame has an invalid/zero page ID and no pins, it's unallocated space
		if bpm.descriptors[i].pageID == 0 && bpm.descriptors[i].pinCount == 0 && len(bpm.pageTable) <= i {
			return FrameID(i), nil
		}
	}

	// Second pass: Clock Eviction algorithm loop
	// We scan up to 2 full rotations of the pool size to find an unpinned frame
	for scanCount := 0; scanCount < bpm.poolSize*2; scanCount++ {
		frameID := bpm.clockHand
		desc := &bpm.descriptors[frameID]

		// Advance clock hand for the next turn
		bpm.clockHand = (bpm.clockHand + 1) % FrameID(bpm.poolSize)

		// A pinned page can never be evicted
		if desc.pinCount > 0 {
			continue
		}

		// If the page was recently used (refBit is true), give it a second chance
		if desc.refBit {
			desc.refBit = false
			continue
		}

		// Found a victim! Pin count is 0 and refBit is false.
		return frameID, nil
	}

	return 0, errors.New("all pages in the buffer pool are currently pinned")
}