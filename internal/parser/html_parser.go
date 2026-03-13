package parser

import (
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"github.com/PuerkitoBio/goquery"
)

func cleanColumnName(name string) string {
	name = strings.TrimSpace(name)
	name = strings.ReplaceAll(name, "\n", " ")
	name = strings.ReplaceAll(name, "\r", " ")
	name = strings.ReplaceAll(name, "\t", " ")

	re := regexp.MustCompile(`\s+`)
	name = re.ReplaceAllString(name, "_")

	name = strings.Trim(name, "_")

	return name
}

func ParseTable(url string, tableIndex int, cssSelector string) ([]string, [][]string, error) {
	
req, err := http.NewRequest("GET", url, nil)
if err != nil {
    return nil, nil, err
}

req.Header.Set("User-Agent", "dynamic-ingestor-bot/1.0")
client := &http.Client{}
resp, err := client.Do(req)
if err != nil {
    return nil, nil, err
}
	defer resp.Body.Close()

	doc, err := goquery.NewDocumentFromReader(resp.Body)
	if err != nil {
		return nil, nil, err
	}

	var table *goquery.Selection

	if cssSelector != "" {
		table = doc.Find(cssSelector).First()
	} else {
		tables := doc.Find("table")
		if tableIndex >= tables.Length() {
			return nil, nil, fmt.Errorf("table index %d out of range (found %d tables)", tableIndex, tables.Length())
		}
		table = tables.Eq(tableIndex)
	}

	var headers []string
	var rows [][]string

	table.Find("tr").Each(func(i int, s *goquery.Selection) {
		var row []string

		s.Find("th,td").Each(func(_ int, cell *goquery.Selection) {
			cellText := strings.TrimSpace(cell.Text())
			row = append(row, cellText)
		})

		if i == 0 {
			for _, header := range row {
				headers = append(headers, cleanColumnName(header))
			}
		} else {
			rows = append(rows, row)
		}
	})

	return headers, rows, nil
}