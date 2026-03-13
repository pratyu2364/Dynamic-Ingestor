package db

import (
	"database/sql"
	"fmt"
	"strings"
)

func sanitizeIdentifier(identifier string) string {
	return `"` + strings.ReplaceAll(identifier, `"`, `""`) + `"`
}

func sanitizeType(typ string) string {
	validTypes := map[string]bool{
		"INT": true, "TEXT": true, "BIGINT": true,
		"VARCHAR": true, "TIMESTAMP": true,
	}
	upperType := strings.ToUpper(typ)
	if validTypes[upperType] {
		return upperType
	}
	return "TEXT"
}

func CreateTable(db *sql.DB, table string, schema map[string]string) error {
	query := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (row_hash TEXT PRIMARY KEY,", sanitizeIdentifier(table))

	for col, typ := range schema {
		query += fmt.Sprintf("%s %s,", sanitizeIdentifier(col), sanitizeType(typ))
	}

	query += "ingested_at TIMESTAMP DEFAULT NOW())"

	_, err := db.Exec(query)

	return err
}