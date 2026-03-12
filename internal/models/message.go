package models

package models

type Message struct {
	TableName string                 `json:"table_name"`
	Schema    map[string]string      `json:"schema"`
	Row       map[string]interface{} `json:"row"`
	RowHash   string                 `json:"row_hash"`
	Retry     int                    `json:"retry"`
}