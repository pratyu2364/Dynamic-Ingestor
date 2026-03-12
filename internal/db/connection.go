package db

import (
	"database/sql"
	"fmt"

	_ "github.com/lib/pq"
)

func NewConnection(host string, port int, user string, pass string, dbname string) (*sql.DB, error) {

	conn := fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=%s sslmode=disable",
		host,
		port,
		user,
		pass,
		dbname,
	)

	return sql.Open("postgres", conn)
}