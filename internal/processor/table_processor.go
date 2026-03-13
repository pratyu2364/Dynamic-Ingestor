package processor

import (
	"database/sql"
	"dynamic-ingestor/internal/db"
	"dynamic-ingestor/internal/models"
)

type TableProcessor struct {
	DB *sql.DB
}

func NewProcessor(dbConn *sql.DB) *TableProcessor {
	return &TableProcessor{DB: dbConn}
}

func (p *TableProcessor) Process(msg models.Message) error {

	err := db.CreateTable(p.DB, msg.TableName, msg.Schema)

	if err != nil {
		return err
	}

	query, args := db.BuildInsertQuery(msg.TableName, msg.Row)

	args = append([]interface{}{msg.RowHash}, args...)

	_, err = p.DB.Exec(query, args...)

	return err
}