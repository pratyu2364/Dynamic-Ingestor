package schema

import (
	"strconv"
	"strings"
)

func InferSchema(headers []string, rows [][]string) map[string]string {
	schema := map[string]string{}

	for i, h := range headers {
		colType := inferColumnType(i, rows)
		schema[h] = colType
	}

	return schema
}

func inferColumnType(colIndex int, rows [][]string) string {
	if len(rows) == 0 {
		return "TEXT"
	}

	isInt := true
	isBigInt := false

	for _, r := range rows {
		if colIndex >= len(r) {
			continue
		}

		val := strings.TrimSpace(r[colIndex])
		if val == "" {
			continue
		}

		cleanVal := strings.ReplaceAll(val, ",", "")

		num, err := strconv.ParseInt(cleanVal, 10, 64)
		if err != nil {
			isInt = false
			break
		}

		if num > 2147483647 || num < -2147483648 {
			isBigInt = true
		}
	}

	if isInt {
		if isBigInt {
			return "BIGINT"
		}
		return "INT"
	}

	return "TEXT"
}