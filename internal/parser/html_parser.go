package parser

import (
	"net/http"
	"github.com/PuerkitoBio/goquery"
)

func ParseTable(url string) ([]string, [][]string, error) {

	resp, err := http.Get(url)
	if err != nil {
		return nil, nil, err
	}

	doc, err := goquery.NewDocumentFromReader(resp.Body)
	if err != nil {
		return nil, nil, err
	}

	var headers []string
	var rows [][]string

	doc.Find("table").First().Find("tr").Each(func(i int, s *goquery.Selection) {

		var row []string

		s.Find("th,td").Each(func(_ int, cell *goquery.Selection) {
			row = append(row, cell.Text())
		})

		if i == 0 {
			headers = row
		} else {
			rows = append(rows, row)
		}
	})

	return headers, rows, nil
}