package main

import (
	"bytes"
	"encoding/binary"
	"errors"
)

// DataType restricts what fields can be added to tables
type DataType uint8

const (
	TypeInt64   DataType = 1
	TypeBoolean DataType = 2
	TypeString  DataType = 3 // Variable length string up to 255 chars
)

// Value holds a strongly typed runtime variant value
type Value struct {
	Type     DataType
	IntVal   int64
	BoolVal  bool
	StrVal   string
}

// Column represents a single attribute definition
type Column struct {
	Name string
	Type DataType
}

// TableSchema defines the full architecture of a user-created table
type TableSchema struct {
	Name       string
	RootPageID PageID // Where this table's raw data rows start
	Columns    []Column
}

// SerializeRow converts a list of typed values into a compact byte stream
func SerializeRow(values []Value) ([]byte, error) {
	buf := new(bytes.Buffer)
	for _, val := range values {
		switch val.Type {
		case TypeInt64:
			if err := binary.Write(buf, binary.BigEndian, val.IntVal); err != nil { return nil, err }
		case TypeBoolean:
			b := uint8(0)
			if val.BoolVal { b = 1 }
			buf.WriteByte(b)
		case TypeString:
			if len(val.StrVal) > 255 { return nil, errors.New("string column entry exceeds 255 bytes limit") }
			buf.WriteByte(uint8(len(val.StrVal)))
			buf.WriteString(val.StrVal)
		}
	}
	return buf.Bytes(), nil
}

// DeserializeRow extracts an array of concrete runtime values using a table's schema definitions
func DeserializeRow(rowData []byte, schema *TableSchema) ([]Value, error) {
	buf := bytes.NewReader(rowData)
	values := make([]Value, len(schema.Columns))

	for i, col := range schema.Columns {
		switch col.Type {
		case TypeInt64:
			var v int64
			if err := binary.Read(buf, binary.BigEndian, &v); err != nil { return nil, err }
			values[i] = Value{Type: TypeInt64, IntVal: v}
		case TypeBoolean:
			b, err := buf.ReadByte()
			if err != nil { return nil, err }
			values[i] = Value{Type: TypeBoolean, BoolVal: b == 1}
		case TypeString:
			strLen, err := buf.ReadByte()
			if err != nil { return nil, err }
			strBytes := make([]byte, strLen)
			if _, err := buf.Read(strBytes); err != nil { return nil, err }
			values[i] = Value{Type: TypeString, StrVal: string(strBytes)}
		}
	}
	return values, nil
}

// SystemCatalog holds all schemas in memory for fast validation checks
type SystemCatalog struct {
	tables map[string]*TableSchema
}

func NewSystemCatalog() *SystemCatalog {
	return &SystemCatalog{tables: make(map[string]*TableSchema)}
}

// SerializeCatalog packs all table schemas into a 4KB page.
// Layout: [TableCount (2B)] | Loop: [TableNameLen (1B)][TableName][RootPageID (8B)][ColCount (1B)] | Inner Loop: [ColNameLen (1B)][ColName][ColType (1B)]
func SerializeCatalog(catalog *SystemCatalog, page []byte) error {
	buf := new(bytes.Buffer)
	
	// Write number of tables (2 bytes)
	if err := binary.Write(buf, binary.BigEndian, uint16(len(catalog.tables))); err != nil {
		return err
	}

	for _, schema := range catalog.tables {
		// Table Name length and string
		if len(schema.Name) > 255 { return errors.New("table name too long") }
		buf.WriteByte(uint8(len(schema.Name)))
		buf.WriteString(schema.Name)

		// Root Page ID
		if err := binary.Write(buf, binary.BigEndian, uint64(schema.RootPageID)); err != nil {
			return err
		}

		// Column Count
		if len(schema.Columns) > 255 { return errors.New("too many columns") }
		buf.WriteByte(uint8(len(schema.Columns)))

		for _, col := range schema.Columns {
			if len(col.Name) > 255 { return errors.New("column name too long") }
			buf.WriteByte(uint8(len(col.Name)))
			buf.WriteString(col.Name)
			buf.WriteByte(uint8(col.Type))
		}
	}

	if buf.Len() > PageSize {
		return errors.New("catalog schemas exceed single 4KB page capacity limit")
	}

	// Safely clear out old data and copy serialized buffer to the fixed page bounds
	copy(page, make([]byte, PageSize))
	copy(page, buf.Bytes())
	return nil
}

// DeserializeCatalog reconstructs the schema mappings out of raw page bytes on startup
func DeserializeCatalog(page []byte) (*SystemCatalog, error) {
	catalog := NewSystemCatalog()
	buf := bytes.NewReader(page)

	var tableCount uint16
	if err := binary.Read(buf, binary.BigEndian, &tableCount); err != nil {
		return nil, err
	}

	for i := uint16(0); i < tableCount; i++ {
		nameLen, _ := buf.ReadByte()
		nameBytes := make([]byte, nameLen)
		_, _ = buf.Read(nameBytes)
		tableName := string(nameBytes)

		var rootPage uint64
		if err := binary.Read(buf, binary.BigEndian, &rootPage); err != nil {
			return nil, err
		}

		colCount, _ := buf.ReadByte()
		columns := make([]Column, colCount)

		for j := uint8(0); j < colCount; j++ {
			cNameLen, _ := buf.ReadByte()
			cNameBytes := make([]byte, cNameLen)
			_, _ = buf.Read(cNameBytes)
			
			cType, _ := buf.ReadByte()
			columns[j] = Column{Name: string(cNameBytes), Type: DataType(cType)}
		}

		catalog.tables[tableName] = &TableSchema{
			Name:       tableName,
			RootPageID: PageID(rootPage),
			Columns:    columns,
		}
	}

	return catalog, nil
}
