package schema

import "strconv"

func InferSchema(headers []string, rows [][]string) map[string]string {

	schema := map[string]string{}

	for i, h := range headers {

		isInt := true

		for _, r := range rows {

			if _, err := strconv.Atoi(r[i]); err != nil {
				isInt = false
				break
			}
		}

		if isInt {
			schema[h] = "INT"
		} else {
			schema[h] = "TEXT"
		}
	}

	return schema
}