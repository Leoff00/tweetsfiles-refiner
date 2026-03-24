package main

import (
	"bytes"
	"encoding/csv"
	"fmt"
	"io"
)

func readCSVContent(name string, content []byte) error {
	reader := csv.NewReader(bytes.NewReader(content))
	reader.FieldsPerRecord = -1
	reader.LazyQuotes = true

	header, err := reader.Read()
	if err != nil {
		if err == io.EOF {
			return fmt.Errorf("csv file is empty")
		}
		return fmt.Errorf("read csv header: %w", err)
	}

	rows := 0
	for {
		_, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("read csv row %d: %w", rows+1, err)
		}
		rows++
	}

	fmt.Printf("csv loaded name=%s columns=%d rows=%d\n", name, len(header), rows)
	return nil
}
