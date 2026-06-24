package main

import (
	"os"
	"sync"
	"fmt"
	"errors"
)

// Define core storage constraints
const (
	PageSize = 4096 // 4KB fixed size pages
)

// PageID is a unique identifier for a physical block on disk
type PageID uint64

// DiskManager handles physical read and write operations to the database file.
type DiskManager struct {
	mu       sync.Mutex
	file     *os.File
	numPages uint64
}

// NewDiskManager initializes or opens an existing database file.
func NewDiskManager(dbPath string) (*DiskManager, error) {
	// os.O_CREATE: create if missing
	// os.O_RDWR: read/write capabilities
	// os.O_SYNC: can be supplemented by explicit file.Sync() for absolute durability
	file, err := os.OpenFile(dbPath, os.O_CREATE|os.O_RDWR, 0666)
	if err != nil {
		return nil, fmt.Errorf("failed to open db file: %w", err)
	}

	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("failed to stat db file: %w", err)
	}

	size := info.Size()
	if size%PageSize != 0 {
		file.Close()
		return nil, errors.New("database file size is not a multiple of PageSize (corrupted)")
	}

	return &DiskManager{
		file:     file,
		numPages: uint64(size / PageSize),
	}, nil
}

// AllocatePage grows the file by one fixed-size page and returns its ID.
func (dm *DiskManager) AllocatePage() (PageID, error) {
	dm.mu.Lock()
	defer dm.mu.Unlock()

	newPageID := PageID(dm.numPages)
	offset := int64(newPageID) * PageSize

	// Initialize the page on disk with empty bytes to claim the space safely
	emptyPage := make([]byte, PageSize)
	_, err := dm.file.WriteAt(emptyPage, offset)
	if err != nil {
		return 0, fmt.Errorf("failed to allocate space for page %d: %w", newPageID, err)
	}

	// FORCE SYNC: Ensure the file growth is committed to disk hardware 
	// before the database tries to use this PageID anywhere else.
	if err := dm.file.Sync(); err != nil {
		return 0, fmt.Errorf("failed to sync allocated page %d: %w", newPageID, err)
	}

	dm.numPages++
	return newPageID, nil
}

// ReadPage fetches a 4KB chunk of data from disk into the provided buffer.
func (dm *DiskManager) ReadPage(pageID PageID, pageData []byte) error {
	if len(pageData) != PageSize {
		return errors.New("buffer size must exactly match PageSize")
	}

	offset := int64(pageID) * PageSize

	// ReadAt handles concurrent reads safely, but we use a localized approach
	_, err := dm.file.ReadAt(pageData, offset)
	if err != nil {
		return fmt.Errorf("failed to read page %d: %w", pageID, err)
	}
	return nil
}

// WritePage commits a 4KB buffer directly to its specific slot on disk.
func (dm *DiskManager) WritePage(pageID PageID, pageData []byte) error {
	if len(pageData) != PageSize {
		return errors.New("buffer size must exactly match PageSize")
	}

	offset := int64(pageID) * PageSize

	_, err := dm.file.WriteAt(pageData, offset)
	if err != nil {
		return fmt.Errorf("failed to write page %d: %w", pageID, err)
	}

	// Crucial for ACID Durability: flush OS buffers to physical disk
	err = dm.file.Sync()
	if err != nil {
		return fmt.Errorf("failed to sync page %d to disk hardware: %w", pageID, err)
	}

	return nil
}

// Close safely shuts down file handles.
func (dm *DiskManager) Close() error {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	return dm.file.Close()
}