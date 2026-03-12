package db

import (
	"database/sql"
	"fmt"
)

func CreateTable(db *sql.DB, table string, schema map[string]string) error {

	query := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (row_hash TEXT PRIMARY KEY,", table)

	for col, typ := range schema {
		query += fmt.Sprintf("%s %s,", col, typ)
	}

	query += "ingested_at TIMESTAMP DEFAULT NOW())"

	_, err := db.Exec(query)

	return err
}