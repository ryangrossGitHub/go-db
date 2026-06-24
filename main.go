package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"
	"time"
)

// Global constant to lock down the location of our System Catalog
const CatalogPageID = PageID(0)

func main() {
	fmt.Println("==================================================")
	fmt.Println("       		(U) Go DB v0.1.0  	 		        ")
	fmt.Println("==================================================")

	dbPath := "db/database.db"
	walPath := "db/database.wal"

	// 1. Initialize Storage Layers
	diskManager, err := NewDiskManager(dbPath)
	if err != nil {
		fmt.Printf("Fatal Disk Error: %v\n", err)
		return
	}
	defer diskManager.Close()

	bufferPool := NewBufferPoolManager(1024, diskManager)

	// 2. Initialize WAL & Run Crash Recovery
	logManager, err := NewLogManager(walPath)
	if err != nil {
		fmt.Printf("Fatal WAL Error: %v\n", err)
		return
	}
	defer logManager.Close()

	recoveryManager := NewRecoveryManager(walPath, diskManager, bufferPool)
	if err := recoveryManager.RunRecovery(); err != nil {
		fmt.Printf("Recovery Failed: %v\n", err)
		return
	}

	// 3. Initialize Concurrency & Transaction Managers
	lockManager := NewLockManager()
	txManager := NewTransactionManager(logManager, bufferPool, lockManager)

	// START THE DEADLOCK DETECTOR: Wake up every 500ms to evaluate graph cycles
	detector := NewDeadlockDetector(lockManager, txManager, 500*time.Millisecond)
	detector.Start()
	defer detector.Stop() // Cleans up thread resource loops when application shuts down

	// 4. BOOTSTRAP SYSTEM CATALOG (Page 0)
	var catalog *SystemCatalog
	var targetDataPage PageID
	var indexRootPage PageID

	if diskManager.numPages == 0 {
		// 1. Page 0 = System Catalog Metadata
		catPageID, _ := diskManager.AllocatePage() // Yields Page 0
		catalog = NewSystemCatalog()
		catPageBytes, _ := bufferPool.FetchPage(catPageID)
		_ = SerializeCatalog(catalog, catPageBytes)
		_ = bufferPool.UnpinPage(catPageID, true)
		_ = bufferPool.FlushPage(catPageID)

		// 2. Page 1 = Table Data Heap Rows
		targetDataPage, _ = diskManager.AllocatePage() // Yields Page 1
		heapPageBytes, _ := bufferPool.FetchPage(targetDataPage)
		InitSlottedPage(heapPageBytes)
		_ = bufferPool.UnpinPage(targetDataPage, true)
		_ = bufferPool.FlushPage(targetDataPage)

		// 3. Page 2 = Clean B+ Tree Leaf Node Node Index
		indexRootPage, _ = diskManager.AllocatePage() // Yields Page 2
		indexPageBytes, _ := bufferPool.FetchPage(indexRootPage)
		InitIndexPage(indexPageBytes, true) 
		_ = bufferPool.UnpinPage(indexRootPage, true)
		_ = bufferPool.FlushPage(indexRootPage)

		fmt.Printf("Fresh Boot: Data Page is %d, Index Root Page is %d\n", targetDataPage, indexRootPage)
	} else {
		// Existing database resume mapping properties explicitly
		targetDataPage = 1
		indexRootPage = 2
		
		catPageBytes, _ := bufferPool.FetchPage(CatalogPageID)
		catalog, _ = DeserializeCatalog(catPageBytes)
		_ = bufferPool.UnpinPage(CatalogPageID, false)
		fmt.Printf("Loaded existing catalog. Resuming index root page: %d\n", indexRootPage)
	}

	// VALIDATE THIS LINE: Make sure it maps strictly to indexRootPage (Page 2)
	index := NewBPlusTreeIndex(indexRootPage, bufferPool, txManager)


	// 5. Interactive REPL Prompt Loop
	scanner := bufio.NewScanner(os.Stdin)
	fmt.Println("\nDatabase Engine Ready. Try typing:")
	fmt.Println("  CREATE TABLE users ( id INT, age INT );")
	fmt.Println("  INSERT INTO users VALUES (42, 101);")

	for {
		fmt.Print("go-db> ")
		if !scanner.Scan() {
			break
		}

		if err := scanner.Err(); err != nil {
			fmt.Printf("Error encountered while scanning: %v\n", err)
		}

		input := strings.TrimSpace(scanner.Text())
		if input == "" {
			continue
		}

		if strings.ToUpper(input) == "EXIT" {
			fmt.Println("Flushing memory cache...")
			_ = bufferPool.FlushAllPages()
			break
		}

		// Wrap the command in an isolated atomic transaction boundary
		tx, err := txManager.Begin()
		if err != nil {
			fmt.Printf("Tx Begin Error: %v\n", err)
			continue
		}

		// PASS TO THE DDL & QUERY EXECUTOR
		ExecuteDDLAndQuery(input, tx, catalog, diskManager, bufferPool, CatalogPageID, index)

		// Commit the transaction to disk hardware
		err = txManager.Commit(tx)
		if err != nil {
			fmt.Printf("[Tx %d] Commit failed: %v\n", tx.TxID, err)
			_ = txManager.Abort(tx)
		}
	}
}