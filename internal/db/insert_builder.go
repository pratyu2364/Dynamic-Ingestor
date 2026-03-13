package db

import (
	"fmt"
	"strings"
)

func BuildInsertQuery(table string, row map[string]interface{}) (string, []interface{}) {
	cols := []string{"row_hash"}
	vals := []interface{}{}
	placeholders := []string{}

	i := 1

	for col, val := range row {
		cols = append(cols, sanitizeIdentifier(col))
		placeholders = append(placeholders, fmt.Sprintf("$%d", i+1))
		vals = append(vals, val)
		i++
	}

	query := fmt.Sprintf(
		"INSERT INTO %s (%s) VALUES ($1,%s) ON CONFLICT (row_hash) DO NOTHING",
		sanitizeIdentifier(table),
		strings.Join(cols, ","),
		strings.Join(placeholders, ","),
	)

	return query, vals
}