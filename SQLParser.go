package main

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
)

// TokenType represents the classification of a text fragment
type TokenType int

const (
	OpEq TokenType = iota + 10 // =
	OpNeq                      // !=
	OpLt                       // <
	OpGt                       // >
	OpLte                      // <=
	OpGte                      // >=
)

// WhereCondition holds the relational context for a query filter
type WhereCondition struct {
	TargetColumn string
	Operator     string // "=", "!=", "<", ">", "<=", ">="
	CompareValue Value
}

const (
	TokenKeyword TokenType = iota
	TokenIdentifier
	TokenNumeric
	TokenSymbol
	TokenEOF
)

// Token represents a singular meaningful unit of SQL text
type Token struct {
	Type  TokenType
	Value string
}

// CommandType defines what action the engine must perform
type CommandType int

const (
	CmdInsert CommandType = iota
	CmdSelect
	CmdCreate
	CmdDelete
	CmdUpdate
)

// ASTStatement holds the fully parsed blueprint for engine execution
type ASTStatement struct {
	Type      CommandType
	TableName string
	RowValues     []Value
	NewTableCols  []Column // Populated exclusively by CmdCreate
	Condition     *WhereCondition  // Used by CmdSelect / CmdDelete (nil means full scan)
	UpdateColumn  string
	UpdateValue   Value
}

type Lexer struct {
	input  string
	pos    int
	length int
}

func NewLexer(input string) *Lexer {
	return &Lexer{input: input, pos: 0, length: len(input)}
}

// NextToken scans the next valid token out of the string buffer
func (l *Lexer) NextToken() Token {
	l.skipWhitespace()

	if l.pos >= l.length {
		return Token{Type: TokenEOF, Value: ""}
	}

	ch := l.input[l.pos]

	// Handle Symbols
	if ch == '!' && l.pos+1 < l.length && l.input[l.pos+1] == '=' {
		l.pos += 2
		return Token{Type: TokenSymbol, Value: "!="}
	}
	if ch == '<' {
			if l.pos+1 < l.length && l.input[l.pos+1] == '=' { l.pos += 2; return Token{Type: TokenSymbol, Value: "<="} }
			l.pos++; return Token{Type: TokenSymbol, Value: "<"}
	}
	if ch == '>' {
			if l.pos+1 < l.length && l.input[l.pos+1] == '=' { l.pos += 2; return Token{Type: TokenSymbol, Value: ">="} }
			l.pos++; return Token{Type: TokenSymbol, Value: ">"}
	}
	// Handle text literal tokens wrapped inside single quotes: 'hello'
	if ch == '\'' {
			l.pos++ // Skip open quote
			start := l.pos
			for l.pos < l.length && l.input[l.pos] != '\'' { l.pos++ }
			val := l.input[start:l.pos]
			l.pos++ // Skip closing quote
			return Token{Type: TokenIdentifier, Value: val} // Treat text as unique identifier payload
	}

	// Handle Numeric Digits
	if unicode.IsDigit(rune(ch)) {
		start := l.pos
		for l.pos < l.length && unicode.IsDigit(rune(l.input[l.pos])) {
			l.pos++
		}
		return Token{Type: TokenNumeric, Value: l.input[start:l.pos]}
	}

	// Handle Identifiers and Keywords
	if unicode.IsLetter(rune(ch)) {
		start := l.pos
		for l.pos < l.length && (unicode.IsLetter(rune(l.input[l.pos])) || unicode.IsDigit(rune(l.input[l.pos]))) {
			l.pos++
		}
		val := l.input[start:l.pos]
		upperVal := strings.ToUpper(val)
		
		if upperVal == "INSERT" || upperVal == "INTO" || upperVal == "VALUES" || 
		   upperVal == "SELECT" || upperVal == "FROM" || upperVal == "WHERE" ||
		   upperVal == "CREATE" || upperVal == "TABLE" || upperVal == "INT" || 
		   upperVal == "BOOLEAN" || upperVal == "STRING" || upperVal == "TEXT" ||
		   upperVal == "DELETE" || upperVal == "TRUE" || upperVal == "FALSE" ||
		   upperVal == "UPDATE" || upperVal == "SET" { 
					return Token{Type: TokenKeyword, Value: upperVal}
		}
		return Token{Type: TokenIdentifier, Value: val}
	}

	l.pos++
	return Token{Type: TokenSymbol, Value: string(ch)} // Fallback
}

func (l *Lexer) skipWhitespace() {
	for l.pos < l.length && unicode.IsSpace(rune(l.input[l.pos])) {
		l.pos++
	}
}

type SQLParser struct {
	lexer        *Lexer
	currentToken Token
}

func NewSQLParser(input string) *SQLParser {
	p := &SQLParser{lexer: NewLexer(input)}
	p.nextToken() // Load initial token
	return p
}

func (p *SQLParser) nextToken() {
	p.currentToken = p.lexer.NextToken()
}

// Parse converts raw SQL text into an AST structure
func (p *SQLParser) Parse() (*ASTStatement, error) {
	if p.currentToken.Type != TokenKeyword {
		return nil, fmt.Errorf("unexpected starting token: %s", p.currentToken.Value)
	}

	switch p.currentToken.Value {
		case "INSERT":
			return p.parseInsert()
		case "SELECT":
			return p.parseSelect()
		case "CREATE":
			return p.parseCreate()
		case "DELETE": 
			return p.parseDelete()
		case "UPDATE":
			return p.parseUpdate()
		default:
			return nil, fmt.Errorf("unsupported SQL command: %s", p.currentToken.Value)
	}
}

// Parses: UPDATE <tableName> SET <column> = <value> WHERE <column> = <value>;
func (p *SQLParser) parseUpdate() (*ASTStatement, error) {
	p.nextToken() // Consume 'UPDATE'

	if p.currentToken.Type != TokenIdentifier {
		return nil, fmt.Errorf("expected table name, got: %s", p.currentToken.Value)
	}
	tableName := p.currentToken.Value
	p.nextToken()

	if err := p.expectKeyword("SET"); err != nil { return nil, err }
	p.nextToken()

	if p.currentToken.Type != TokenIdentifier {
		return nil, fmt.Errorf("expected update column target, got: %s", p.currentToken.Value)
	}
	updateCol := p.currentToken.Value
	p.nextToken()

	if p.currentToken.Value != "=" {
		return nil, fmt.Errorf("expected '=', got: %s", p.currentToken.Value)
	}
	p.nextToken()

	// Parse the new assignment value
	var newVal Value
	if p.currentToken.Type == TokenNumeric {
		num, _ := strconv.ParseInt(p.currentToken.Value, 10, 64)
		newVal = Value{Type: TypeInt64, IntVal: num}
	} else if p.currentToken.Value == "TRUE" || p.currentToken.Value == "FALSE" {
		newVal = Value{Type: TypeBoolean, BoolVal: p.currentToken.Value == "TRUE"}
	} else {
		newVal = Value{Type: TypeString, StrVal: p.currentToken.Value}
	}
	p.nextToken()

	// Parse optional WHERE clause (if absent, updates all rows)
	var cond *WhereCondition
	if p.currentToken.Type == TokenKeyword && p.currentToken.Value == "WHERE" {
		p.nextToken() // Consume 'WHERE'
		
		targetCol := p.currentToken.Value
		p.nextToken()
		
		op := p.currentToken.Value
		p.nextToken()
		
		var compVal Value
		if p.currentToken.Type == TokenNumeric {
			num, _ := strconv.ParseInt(p.currentToken.Value, 10, 64)
			compVal = Value{Type: TypeInt64, IntVal: num}
		} else if p.currentToken.Value == "TRUE" || p.currentToken.Value == "FALSE" {
			compVal = Value{Type: TypeBoolean, BoolVal: p.currentToken.Value == "TRUE"}
		} else {
			compVal = Value{Type: TypeString, StrVal: p.currentToken.Value}
		}
		p.nextToken()
		
		cond = &WhereCondition{TargetColumn: targetCol, Operator: op, CompareValue: compVal}
	}

	if p.currentToken.Type == TokenSymbol && p.currentToken.Value == ";" {
		p.nextToken()
	}

	return &ASTStatement{
		Type:         CmdUpdate,
		TableName:    tableName,
		UpdateColumn: updateCol,
		UpdateValue:  newVal,
		Condition:    cond,
	}, nil
}


// Parses: CREATE TABLE <tableName> ( <colName> INT, <colName> INT );
func (p *SQLParser) parseCreate() (*ASTStatement, error) {
	p.nextToken() // Consume 'CREATE'
		p.nextToken() // Consume 'TABLE'
		tableName := p.currentToken.Value
		p.nextToken()
		p.nextToken() // Consume '('

		var columns []Column
		for {
			colName := p.currentToken.Value
			p.nextToken()
			
			var t DataType
			switch p.currentToken.Value {
			case "INT": t = TypeInt64
			case "BOOLEAN": t = TypeBoolean
			case "STRING", "TEXT": t = TypeString
			default: return nil, fmt.Errorf("invalid column type declaration: %s", p.currentToken.Value)
			}
			p.nextToken()
			
			columns = append(columns, Column{Name: colName, Type: t})
			if p.currentToken.Type == TokenSymbol && p.currentToken.Value == "," {
				p.nextToken()
				continue
			}
			break
		}
		return &ASTStatement{Type: CmdCreate, TableName: tableName, NewTableCols: columns}, nil
}

// Parses: INSERT INTO <tableName> VALUES (<key>, <value>);
func (p *SQLParser) parseInsert() (*ASTStatement, error) {
	p.nextToken() // Consume 'INSERT'
	
	if err := p.expectKeyword("INTO"); err != nil { return nil, err }
	p.nextToken()

	if p.currentToken.Type != TokenIdentifier {
		return nil, fmt.Errorf("expected table name, got: %s", p.currentToken.Value)
	}
	tableName := p.currentToken.Value
	p.nextToken()

	if err := p.expectKeyword("VALUES"); err != nil { return nil, err }
	p.nextToken()

	if err := p.expectSymbol("("); err != nil { return nil, err }
	p.nextToken()

	var rowValues []Value

	// Loop to extract an arbitrary sequence of varied schema arguments
	for {
		var val Value
		
		switch p.currentToken.Type {
		case TokenNumeric:
			num, err := strconv.ParseInt(p.currentToken.Value, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("integer conversion bounds overflow: %w", err)
			}
			val = Value{Type: TypeInt64, IntVal: num}
			p.nextToken()

		case TokenKeyword:
			upperVal := strings.ToUpper(p.currentToken.Value)
			if upperVal == "TRUE" || upperVal == "FALSE" {
				// FORCE: Ensure TypeBoolean (constant 2) is strictly set here
				val = Value{Type: TypeBoolean, BoolVal: upperVal == "TRUE"}
				p.nextToken()
			} else {
				return nil, fmt.Errorf("unexpected keyword in values clause: %s", p.currentToken.Value)
			}

		case TokenIdentifier:
			// Our upgraded Lexer passes single-quoted strings like 'Alice' as identifiers
			val = Value{Type: TypeString, StrVal: p.currentToken.Value}
			p.nextToken()

		default:
			return nil, fmt.Errorf("unexpected value token variant: %s", p.currentToken.Value)
		}

		rowValues = append(rowValues, val)

		// Check if another column value follows
		if p.currentToken.Type == TokenSymbol && p.currentToken.Value == "," {
			p.nextToken() // Consume the comma separator and continue loop
			continue
		}
		break
	}

	if err := p.expectSymbol(")"); err != nil { return nil, err }
	p.nextToken()

	if p.currentToken.Type == TokenSymbol && p.currentToken.Value == ";" {
		p.nextToken()
	}

	return &ASTStatement{
		Type:      CmdInsert,
		TableName: tableName,
		RowValues: rowValues, // Pack the generalized array values into the AST
	}, nil
}

// Parses: SELECT FROM <tableName> WHERE KEY = <key>;
// Upgraded parseSelect supporting: SELECT * FROM <tableName>;
func (p *SQLParser) parseSelect() (*ASTStatement, error) {
	p.nextToken() // Consume 'SELECT'
		p.nextToken() // Consume '*'
		p.nextToken() // Consume 'FROM'
		tableName := p.currentToken.Value
		p.nextToken()

		// Handle implicit table scan if no WHERE clause exists
		if p.currentToken.Type == TokenSymbol && p.currentToken.Value == ";" || p.currentToken.Type == TokenEOF {
			return &ASTStatement{Type: CmdSelect, TableName: tableName, Condition: nil}, nil
		}

		p.nextToken() // Consume 'WHERE'
		targetCol := p.currentToken.Value
		p.nextToken()

		op := p.currentToken.Value // Extracts "=", "!=", "<", ">", "<=", ">="
		p.nextToken()

		// Parse comparison value based on layout patterns
		var compVal Value
		if p.currentToken.Type == TokenNumeric {
			num, _ := strconv.ParseInt(p.currentToken.Value, 10, 64)
			compVal = Value{Type: TypeInt64, IntVal: num}
		} else if p.currentToken.Value == "TRUE" || p.currentToken.Value == "FALSE" {
			compVal = Value{Type: TypeBoolean, BoolVal: p.currentToken.Value == "TRUE"}
		} else {
			compVal = Value{Type: TypeString, StrVal: p.currentToken.Value}
		}
		p.nextToken()

		return &ASTStatement{
			Type:      CmdSelect,
			TableName: tableName,
			Condition: &WhereCondition{TargetColumn: targetCol, Operator: op, CompareValue: compVal},
		}, nil
}

// Upgraded to parse: DELETE FROM <tableName> WHERE <column> <operator> <value>;
func (p *SQLParser) parseDelete() (*ASTStatement, error) {
	p.nextToken() // Consume 'DELETE'

	if err := p.expectKeyword("FROM"); err != nil { return nil, err }
	p.nextToken()

	if p.currentToken.Type != TokenIdentifier {
		return nil, fmt.Errorf("expected table name, got: %s", p.currentToken.Value)
	}
	tableName := p.currentToken.Value
	p.nextToken()

	if err := p.expectKeyword("WHERE"); err != nil { return nil, err }
	p.nextToken()

	// 1. Dynamic Column Identifier Mapping (replaces the hardcoded "KEY" string constraint)
	if p.currentToken.Type != TokenIdentifier {
		return nil, fmt.Errorf("expected column target identifier, got: %s", p.currentToken.Value)
	}
	targetCol := p.currentToken.Value
	p.nextToken()

	// 2. Extract comparison mathematical operator tokens (=, !=, <, >, <=, >=)
	op := p.currentToken.Value 
	p.nextToken()

	// 3. Deserialize variant type fields dynamically
	var compVal Value
	if p.currentToken.Type == TokenNumeric {
		num, _ := strconv.ParseInt(p.currentToken.Value, 10, 64)
		compVal = Value{Type: TypeInt64, IntVal: num}
	} else if p.currentToken.Value == "TRUE" || p.currentToken.Value == "FALSE" {
		compVal = Value{Type: TypeBoolean, BoolVal: p.currentToken.Value == "TRUE"}
	} else {
		compVal = Value{Type: TypeString, StrVal: p.currentToken.Value}
	}
	p.nextToken()

	if p.currentToken.Type == TokenSymbol && p.currentToken.Value == ";" {
		p.nextToken()
	}

	// 4. Return the fully integrated WhereCondition configuration mapping
	return &ASTStatement{
		Type:      CmdDelete,
		TableName: tableName,
		Condition: &WhereCondition{
			TargetColumn: targetCol,
			Operator:     op,
			CompareValue: compVal,
		},
	}, nil
}


// Helpers for token constraint verification
func (p *SQLParser) expectKeyword(val string) error {
	if p.currentToken.Type != TokenKeyword || p.currentToken.Value != val {
		return fmt.Errorf("expected keyword %s, got: %s", val, p.currentToken.Value)
	}
	return nil
}

func (p *SQLParser) expectSymbol(val string) error {
	if p.currentToken.Type != TokenSymbol || p.currentToken.Value != val {
		return fmt.Errorf("expected symbol %s, got: %s", val, p.currentToken.Value)
	}
	return nil
}

func (p *SQLParser) parseUint64() (uint64, error) {
	if p.currentToken.Type != TokenNumeric {
		return 0, fmt.Errorf("expected numeric integer, got: %s", p.currentToken.Value)
	}
	val, err := strconv.ParseUint(p.currentToken.Value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("integer conversion bounds overflow: %w", err)
	}
	return val, nil
}
