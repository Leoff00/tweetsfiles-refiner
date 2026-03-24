package main

import (
	"bytes"
	"encoding/csv"
	"fmt"
	"io"
)

var headerTransformMap = map[string]string{
	"user_name":        "author_name",
	"user_location":    "author_location",
	"user_description": "author_description",
	"user_created":     "author_created_at",
	"user_followers":   "author_followers_count",
	"user_friends":     "author_friends_count",
	"user_favourites":  "author_favourites_count",
	"user_verified":    "author_is_verified",
	"date":             "tweet_created_at",
	"text":             "tweet_text",
	"hashtags":         "tweet_hashtags",
	"source":           "tweet_source",
	"is_retweet":       "tweet_is_retweet",
}

func transformCSVHeaders(content []byte) ([]byte, error) {
	reader := csv.NewReader(bytes.NewReader(content))
	reader.FieldsPerRecord = -1
	reader.LazyQuotes = true

	var output bytes.Buffer
	writer := csv.NewWriter(&output)
	defer writer.Flush()

	header, err := reader.Read()
	if err != nil {
		if err == io.EOF {
			return nil, fmt.Errorf("input csv is empty")
		}
		return nil, fmt.Errorf("read input header: %w", err)
	}

	transformedHeader := transformHeaders(header)
	if err := writer.Write(transformedHeader); err != nil {
		return nil, fmt.Errorf("write transformed header: %w", err)
	}

	for {
		row, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read input row: %w", err)
		}

		if err := writer.Write(row); err != nil {
			return nil, fmt.Errorf("write output row: %w", err)
		}
	}

	if err := writer.Error(); err != nil {
		return nil, fmt.Errorf("flush refined csv: %w", err)
	}

	fmt.Printf("csv header transformed in memory bytes=%d\n", output.Len())
	return output.Bytes(), nil
}

func transformHeaders(header []string) []string {
	transformed := make([]string, len(header))
	for i, column := range header {
		if mapped, ok := headerTransformMap[column]; ok {
			transformed[i] = mapped
			continue
		}
		transformed[i] = column
	}
	return transformed
}
