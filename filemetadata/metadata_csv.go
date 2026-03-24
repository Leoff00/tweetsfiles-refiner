package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/leoff00/tweetsfilter/internal/observability"
)

type csvMetadata struct {
	SourceBucket   string
	SourceKey      string
	MetadataKey    string
	FileSizeBytes  int
	ColumnCount    int
	DataRowCount   int
	Headers        []string
	ProcessedAtUTC string
}

func processMetadataMessage(s3Client *s3.Client, metrics *observability.Metrics, s3Path string) error {
	bucket, key, content, err := downloadCSVObject(s3Client, s3Path)
	if err != nil {
		return err
	}

	metadata, err := extractCSVMetadata(bucket, key, content)
	if err != nil {
		return fmt.Errorf("extract csv metadata: %w", err)
	}

	metadataCSV, err := buildMetadataCSV(metadata)
	if err != nil {
		return fmt.Errorf("build metadata csv: %w", err)
	}

	if err := uploadMetadataCSV(s3Client, metrics, metadata.SourceBucket, metadata.MetadataKey, metadataCSV); err != nil {
		return fmt.Errorf("upload metadata csv: %w", err)
	}

	return nil
}

func downloadCSVObject(s3Client *s3.Client, s3Path string) (string, string, []byte, error) {
	bucket, key, err := parseS3Path(s3Path)
	if err != nil {
		return "", "", nil, err
	}

	output, err := s3Client.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return "", "", nil, fmt.Errorf("download object from s3: %w", err)
	}
	defer output.Body.Close()

	content, err := io.ReadAll(output.Body)
	if err != nil {
		return "", "", nil, fmt.Errorf("read downloaded object: %w", err)
	}

	fmt.Printf("downloaded metadata source bucket=%s key=%s bytes=%d\n", bucket, key, len(content))
	return bucket, key, content, nil
}

func extractCSVMetadata(bucket, key string, content []byte) (csvMetadata, error) {
	reader := csv.NewReader(bytes.NewReader(content))
	reader.FieldsPerRecord = -1
	reader.LazyQuotes = true

	header, err := reader.Read()
	if err != nil {
		if err == io.EOF {
			return csvMetadata{}, fmt.Errorf("csv file is empty")
		}
		return csvMetadata{}, fmt.Errorf("read csv header: %w", err)
	}

	rows := 0
	for {
		_, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return csvMetadata{}, fmt.Errorf("read csv row %d: %w", rows+1, err)
		}
		rows++
	}

	return csvMetadata{
		SourceBucket:   bucket,
		SourceKey:      key,
		MetadataKey:    buildMetadataObjectKey(key),
		FileSizeBytes:  len(content),
		ColumnCount:    len(header),
		DataRowCount:   rows,
		Headers:        header,
		ProcessedAtUTC: time.Now().UTC().Format(time.RFC3339),
	}, nil
}

func buildMetadataCSV(metadata csvMetadata) ([]byte, error) {
	var output bytes.Buffer
	writer := csv.NewWriter(&output)

	header := []string{
		"source_bucket",
		"source_key",
		"metadata_key",
		"file_size_bytes",
		"column_count",
		"data_row_count",
		"headers",
		"processed_at_utc",
	}

	row := []string{
		metadata.SourceBucket,
		metadata.SourceKey,
		metadata.MetadataKey,
		strconv.Itoa(metadata.FileSizeBytes),
		strconv.Itoa(metadata.ColumnCount),
		strconv.Itoa(metadata.DataRowCount),
		strings.Join(metadata.Headers, "|"),
		metadata.ProcessedAtUTC,
	}

	if err := writer.Write(header); err != nil {
		return nil, fmt.Errorf("write metadata header: %w", err)
	}
	if err := writer.Write(row); err != nil {
		return nil, fmt.Errorf("write metadata row: %w", err)
	}

	writer.Flush()
	if err := writer.Error(); err != nil {
		return nil, fmt.Errorf("flush metadata csv: %w", err)
	}

	return output.Bytes(), nil
}

func uploadMetadataCSV(s3Client *s3.Client, metrics *observability.Metrics, bucket, key string, content []byte) error {
	_, err := s3Client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket:      aws.String(bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader(content),
		ContentType: aws.String("text/csv"),
	})
	if err != nil {
		return err
	}

	metrics.IncS3UploadEvent("metadata", SERVICE_NAME)
	fmt.Printf("uploaded metadata csv bucket=%s key=%s bytes=%d\n", bucket, key, len(content))
	return nil
}

func parseS3Path(s3Path string) (string, string, error) {
	if strings.TrimSpace(s3Path) == "" {
		return "", "", fmt.Errorf("empty s3 path")
	}

	parsedURL, err := url.Parse(s3Path)
	if err != nil {
		return "", "", fmt.Errorf("parse s3 path: %w", err)
	}

	if parsedURL.Scheme != "s3" {
		return "", "", fmt.Errorf("invalid s3 path scheme: %s", parsedURL.Scheme)
	}

	bucket := strings.TrimSpace(parsedURL.Host)
	key := strings.TrimPrefix(parsedURL.Path, "/")
	if bucket == "" || key == "" {
		return "", "", fmt.Errorf("invalid s3 path bucket=%q key=%q", bucket, key)
	}

	return bucket, key, nil
}

func buildMetadataObjectKey(sourceKey string) string {
	baseName := path.Base(sourceKey)
	baseName = strings.TrimSuffix(baseName, path.Ext(baseName))
	return path.Join("metadata", baseName+"-metadata-refined.csv")
}
