package main

import (
	"fmt"
	"encoding/binary"
	"errors"
)

func ExecuteDDLAndQuery(
	sql string, 
	tx *Transaction, 
	catalog *SystemCatalog, 
	diskManager *DiskManager, 
	bufferPool *BufferPoolManager,
	catalogPageID PageID,
	index *BPlusTreeIndex,
) {
	parser := NewSQLParser(sql)
	ast, err := parser.Parse()
	if err != nil {
		fmt.Println("SQL Syntax Error:", err)
		return
	}

	switch ast.Type {
		case CmdCreate:
			if _, exists := catalog.tables[ast.TableName]; exists {
				fmt.Printf("Error: Table '%s' already exists.\n", ast.TableName)
				return
			}
	
			// 1. Structural Growth: Claim a new unallocated 4KB storage block for this specific table
			newTablePageID, err := diskManager.AllocatePage()
			if err != nil {
				fmt.Println("Storage Error allocating table space:", err)
				return
			}
	
			// 2. Initialize that fresh block as an isolated Slotted Page layout
			page, _ := bufferPool.FetchPage(newTablePageID)
			InitSlottedPage(page)
			_ = bufferPool.UnpinPage(newTablePageID, true)
	
			// 3. Register table structural pointers into memory catalog mapping
			catalog.tables[ast.TableName] = &TableSchema{
				Name:       ast.TableName,
				RootPageID: newTablePageID,
				Columns:    ast.NewTableCols,
			}
	
			// 4. ACID Durability Update: Flush the modified catalog back down to Page 0
			_ = diskManager.WritePage(catalogPageID, func() []byte {
				catPage, _ := bufferPool.FetchPage(catalogPageID)
				_ = SerializeCatalog(catalog, catPage)
				_ = bufferPool.UnpinPage(catalogPageID, true)
				return catPage
			}())
	
			fmt.Printf("Table '%s' created successfully! Storage root allocated at Page %d.\n", ast.TableName, newTablePageID)

		case CmdInsert:
			schema, exists := catalog.tables[ast.TableName]
			if !exists {
				fmt.Printf("Error: Table '%s' not found.\n", ast.TableName)
				return
			}

			// 1. DATA INTEGRITY MATRIX: Validate count match against Catalog configurations
			if len(ast.RowValues) != len(schema.Columns) {
				fmt.Printf("Insertion Error: Column count mismatch. Expected %d fields, got %d.\n", 
					len(schema.Columns), len(ast.RowValues))
				return
			}

			// 2. Type Guard: Ensure user-supplied types match column expectations
			for i, col := range schema.Columns {
				if ast.RowValues[i].Type != col.Type {
					fmt.Printf("Insertion Error: Type mismatch on column '%s'.\n", col.Name)
					return
				}
			}

			// 3. Transform values into our upgraded Tuple Byte Stream format layout
			rowData, err := SerializeRow(ast.RowValues)
			if err != nil {
				fmt.Printf("Serialization Error packing row: %v\n", err)
				return
			}

			// 4. Locate an available page in the multi-page list chain with sufficient room
			currentPageID := schema.RootPageID
			var finalInsertedPage PageID

			for {
				var spaceAvailable bool
				pageBytes, err := bufferPool.FetchPage(currentPageID)
				if err != nil { fmt.Println("Storage Scan error:", err); return }
				
				slotCount := binary.BigEndian.Uint16(pageBytes[HeapOffsetSlotCount : HeapOffsetSlotCount+2])
				freeSpace := binary.BigEndian.Uint16(pageBytes[HeapOffsetFreeSpace : HeapOffsetFreeSpace+2])
				nextPageID := PageID(binary.BigEndian.Uint64(pageBytes[HeapOffsetNextPage : HeapOffsetNextPage+8]))
				
				currentHeaderEnd := uint16(SizeHeader + (int(slotCount) * SizeSlot))
				neededSpace := uint16(SizeSlot + len(rowData)) // Dynamic length calculation!
				
				if currentHeaderEnd+neededSpace <= freeSpace { spaceAvailable = true }
				_ = bufferPool.UnpinPage(currentPageID, false)

				if spaceAvailable {
					finalInsertedPage = currentPageID
					break
				}
				if nextPageID != 0 {
					currentPageID = nextPageID
					continue
				}

				// Allocate next overflow page via DiskManager if full...
				newPageID, err := diskManager.AllocatePage()
				if err != nil { fmt.Println("Allocation failure:", err); return }

				newPageBytes, _ := bufferPool.FetchPage(newPageID)
				InitSlottedPage(newPageBytes)
				binary.BigEndian.PutUint64(newPageBytes[HeapOffsetPrevPage:HeapOffsetPrevPage+8], uint64(currentPageID))
				_ = bufferPool.UnpinPage(newPageID, true)

				_ = index.txManager.ExecuteUpdate(tx, currentPageID, func(oldPageBytes []byte) error {
					binary.BigEndian.PutUint64(oldPageBytes[HeapOffsetNextPage:HeapOffsetNextPage+8], uint64(newPageID))
					return nil
				})
				finalInsertedPage = newPageID
				break
			}

			// 5. Commit the variable-length stream directly into the slotted data layout
			err = index.txManager.ExecuteUpdate(tx, finalInsertedPage, func(pageBytes []byte) error {
				slotID, err := InsertTuple(pageBytes, rowData)
				if err != nil { return err }

				// If inserting on your primary key (assume column 0), keep index updated:
				if len(ast.RowValues) > 0 && ast.RowValues[0].Type == TypeInt64 {
					_ = index.Insert(tx, uint64(ast.RowValues[0].IntVal), finalInsertedPage, slotID)
				}
				
				fmt.Printf("[Tx %d] Inserted row into Table '%s' at Page %d, Slot %d.\n", 
					tx.TxID, schema.Name, finalInsertedPage, slotID)
				return nil
			})

		case CmdSelect:
			schema, exists := catalog.tables[ast.TableName]
			if !exists {
				fmt.Printf("Error: Table '%s' not found.\n", ast.TableName)
				return
			}

			fmt.Println("-----------------------------------------------------------------")
			for _, col := range schema.Columns { fmt.Printf("| %-15s ", col.Name) }
			fmt.Println("|\n-----------------------------------------------------------------")

			currentPageID := schema.RootPageID
			totalRows := 0

			// Walk through table space page-by-page
			for currentPageID != 0 {
				pageBytes, err := bufferPool.FetchPage(currentPageID)
				if err != nil { return }

				slotCount := binary.BigEndian.Uint16(pageBytes[HeapOffsetSlotCount : HeapOffsetSlotCount+2])
				nextPageID := PageID(binary.BigEndian.Uint64(pageBytes[HeapOffsetNextPage : HeapOffsetNextPage+8]))

				for slotID := uint16(0); slotID < slotCount; slotID++ {
					rowData, err := GetTuple(pageBytes, slotID)
					if err != nil { continue } // Row was deleted; skip over safely

					// Convert byte data stream back to typed runtime variants
					rowValues, err := DeserializeRow(rowData, schema)
					if err != nil { continue }

					// Run our upgraded relational condition math evaluator!
					if EvaluateCondition(rowValues, schema, ast.Condition) {
						for _, val := range rowValues {
							switch val.Type {
							case TypeInt64:   fmt.Printf("| %-15d ", val.IntVal)
							case TypeBoolean: fmt.Printf("| %-15t ", val.BoolVal)
							case TypeString:  fmt.Printf("| %-15s ", val.StrVal)
							}
						}
						fmt.Printf("| (Loc: P%d, S%d)\n", currentPageID, slotID)
						totalRows++
					}
				}

				_ = bufferPool.UnpinPage(currentPageID, false)
				currentPageID = nextPageID
			}
			fmt.Println("-----------------------------------------------------------------")
			fmt.Printf("Scan complete. Total matching rows displayed: %d\n", totalRows)

		case CmdDelete:
			schema, exists := catalog.tables[ast.TableName]
			if !exists {
				fmt.Printf("Error: Table '%s' not found.\n", ast.TableName)
				return
			}
	
			currentPageID := schema.RootPageID
			deletedRows := 0
	
			// 1. Walk the physical page chain page-by-page to find matching records
			for currentPageID != 0 {
				// Fetch the raw page from memory (or load from disk if required)
				pageBytes, err := bufferPool.FetchPage(currentPageID)
				if err != nil {
					fmt.Printf("Storage Error during delete traversal: %v\n", err)
					return
				}
	
				slotCount := binary.BigEndian.Uint16(pageBytes[HeapOffsetSlotCount : HeapOffsetSlotCount+2])
				nextPageID := PageID(binary.BigEndian.Uint64(pageBytes[HeapOffsetNextPage : HeapOffsetNextPage+8]))
	
				// Process every tuple record inside this specific 4KB page block
				for slotID := uint16(0); slotID < slotCount; slotID++ {
					rowData, err := GetTuple(pageBytes, slotID)
					if err != nil {
						continue // Already deleted or corrupt; skip over safely
					}
	
					// Convert the raw binary data stream back to typed values
					rowValues, err := DeserializeRow(rowData, schema)
					if err != nil {
						continue
					}
	
					// 2. CRITICAL MATCH STEP: Check if this row satisfies the WHERE clause condition
					if EvaluateCondition(rowValues, schema, ast.Condition) {
						
						// We must isolate the actual page modifications inside the transaction manager!
						// This ensures the deletion event generates correct undo/redo WAL logging entries.
						err = index.txManager.ExecuteUpdate(tx, currentPageID, func(pBytes []byte) error {
							// 1. Set slot offset and length metadata to 0, 0 (Tombstone)
							if err := DeleteTuple(pBytes, slotID); err != nil {
								return err
							}

							// 2. AUTOMATION STEP: Inline Vacuum
							// Instantly defragment this 4KB block in memory. 
							// This collapses the dead space left by the deletion we just performed.
							if err := CompactPage(pBytes); err != nil {
								return fmt.Errorf("failed inline page compaction: %w", err)
							}

							// 3. Keep the B+ Tree search index synced
							if len(rowValues) > 0 && rowValues[0].Type == TypeInt64 {
								_ = index.Remove(tx, uint64(rowValues[0].IntVal))
							}
							return nil
						})
	
						if err != nil {
							fmt.Printf("Failed to execute deletion for slot %d: %v\n", slotID, err)
						} else {
							deletedRows++
						}
					}
				}
	
				// Cleanly unpin the page memory before moving to the next link
				_ = bufferPool.UnpinPage(currentPageID, false)
				currentPageID = nextPageID
			}
	
			fmt.Printf("[Tx %d] Delete command execution complete. Total rows removed: %d\n", 
				tx.TxID, deletedRows)

		case CmdUpdate:
			schema, exists := catalog.tables[ast.TableName]
			if !exists {
				fmt.Printf("Error: Table '%s' not found.\n", ast.TableName)
				return
			}

			// Find the index index of the column we intend to change
			updateColIdx := -1
			for i, col := range schema.Columns {
				if col.Name == ast.UpdateColumn {
					updateColIdx = i
					break
				}
			}
			if updateColIdx == -1 {
				fmt.Printf("Update Error: Column '%s' not found.\n", ast.UpdateColumn)
				return
			}

			// Type check safety boundary verification
			if schema.Columns[updateColIdx].Type != ast.UpdateValue.Type {
				fmt.Println("Update Error: Type mismatch on assignment field.")
				return
			}

			currentPageID := schema.RootPageID
			updatedRows := 0

			// Walk the physical page list sequentially
			for currentPageID != 0 {
				pageBytes, err := bufferPool.FetchPage(currentPageID)
				if err != nil { return }

				slotCount := binary.BigEndian.Uint16(pageBytes[HeapOffsetSlotCount : HeapOffsetSlotCount+2])
				nextPageID := PageID(binary.BigEndian.Uint64(pageBytes[HeapOffsetNextPage : HeapOffsetNextPage+8]))

				for slotID := uint16(0); slotID < slotCount; slotID++ {
					rowData, err := GetTuple(pageBytes, slotID)
					if err != nil { continue } // Skipped if deleted

					rowValues, _ := DeserializeRow(rowData, schema)

					// If row matches our conditional filter expressions, apply update changes
					if EvaluateCondition(rowValues, schema, ast.Condition) {
						rowValues[updateColIdx] = ast.UpdateValue
						newRowData, _ := SerializeRow(rowValues)

						err = index.txManager.ExecuteUpdate(tx, currentPageID, func(pBytes []byte) error {
							// Attempt a standard clean in-place overwrite
							err := UpdateTupleInPlace(pBytes, slotID, newRowData)
							if err == nil {
								return nil // Success! It fit without any special compaction
							}

							// PROACTIVE AUTOMATION STEP: The row size changed. 
							// Before giving up, let's vacuum this page to see if we can free up enough space.
							_ = CompactPage(pBytes)

							// Now attempt to delete the old row and re-insert the updated version 
							// directly into the newly defragmented space on this exact same page.
							_ = DeleteTuple(pBytes, slotID)
							newSlotID, retryErr := InsertTuple(pBytes, newRowData)
							if retryErr == nil {
								// Success! The inline vacuum saved us from allocating a new page.
								// Re-map the B+ Tree index pointer to point to the new slot ID on this same page.
								if len(rowValues) > 0 && rowValues[0].Type == TypeInt64 {
									_ = index.Remove(tx, uint64(rowValues[0].IntVal))
									_ = index.Insert(tx, uint64(rowValues[0].IntVal), currentPageID, newSlotID)
								}
								return nil 
							}

							// TRUE FALLBACK JUMP: The page is completely out of space, even after compaction.
							// Remove it from this page; it must be re-routed to a brand-new overflow page.
							if len(rowValues) > 0 && rowValues[0].Type == TypeInt64 {
								_ = index.Remove(tx, uint64(rowValues[0].IntVal))
							}

							return errors.New("row size changed and page is genuinely full: relocating to overflow page")
						})

						if err == nil {
							updatedRows++
						} else {
							// The row was forced out-of-place. Here, you would call your 
							// generalized multi-page insertion routine to append the new row version to another page.
							fmt.Printf("Row migration triggered: %v\n", err)
						}
					}
				}

				_ = bufferPool.UnpinPage(currentPageID, false)
				currentPageID = nextPageID
			}

			fmt.Printf("[Tx %d] Update execution complete. Total rows mutated: %d\n", tx.TxID, updatedRows)

			
	}
}

// EvaluateCondition returns true if a row's values satisfy the WHERE clause expression
func EvaluateCondition(rowValues []Value, schema *TableSchema, cond *WhereCondition) bool {
	if cond == nil {
		return true // No condition means full table scan matches everything
	}

	// 1. Map column string name to its respective layout index index
	targetIdx := -1
	for i, col := range schema.Columns {
		if col.Name == cond.TargetColumn {
			targetIdx = i
			break
		}
	}
	if targetIdx == -1 {
		return false // Column doesn't exist; evaluate to false
	}

	actualVal := rowValues[targetIdx]
	compVal := cond.CompareValue

	// 2. Enforce type consistency rules
	if actualVal.Type != compVal.Type {
		return false
	}

	// 3. Apply comparison logic matrices
	switch actualVal.Type {
		case TypeInt64:
			switch cond.Operator {
			case "=":  return actualVal.IntVal == compVal.IntVal
			case "!=": return actualVal.IntVal != compVal.IntVal
			case "<":  return actualVal.IntVal < compVal.IntVal
			case ">":  return actualVal.IntVal > compVal.IntVal
			case "<=": return actualVal.IntVal <= compVal.IntVal
			case ">=": return actualVal.IntVal >= compVal.IntVal
			}
		case TypeBoolean:
			if cond.Operator == "=" { return actualVal.BoolVal == compVal.BoolVal }
			if cond.Operator == "!=" { return actualVal.BoolVal != compVal.BoolVal }
		case TypeString:
			if cond.Operator == "=" { return actualVal.StrVal == compVal.StrVal }
			if cond.Operator == "!=" { return actualVal.StrVal != compVal.StrVal }
	}

	return false
}
