package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/url"
	"path"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/leoff00/tweetsfilter/internal/observability"
)

func processMessage(s3Client *s3.Client, metrics *observability.Metrics, path string) error {
	bucket, key, content, err := downloadCSVFile(s3Client, path)
	if err != nil {
		return err
	}

	refinedContent, err := transformCSVHeaders(content)
	if err != nil {
		return fmt.Errorf("transform csv headers: %w", err)
	}

	refinedKey := buildRefinedObjectKey(key)
	if err := uploadCSVFile(s3Client, metrics, bucket, refinedKey, refinedContent); err != nil {
		return fmt.Errorf("upload refined csv: %w", err)
	}

	if err := readCSVContent(refinedKey, refinedContent); err != nil {
		return fmt.Errorf("read refined csv: %w", err)
	}

	return nil
}

func downloadCSVFile(s3Client *s3.Client, s3Path string) (string, string, []byte, error) {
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

	fmt.Printf("downloaded csv from s3 bucket=%s key=%s bytes=%d\n", bucket, key, len(content))
	return bucket, key, content, nil
}

func uploadCSVFile(s3Client *s3.Client, metrics *observability.Metrics, bucket, key string, content []byte) error {
	_, err := s3Client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket:      aws.String(bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader(content),
		ContentType: aws.String("text/csv"),
	})
	if err != nil {
		return err
	}

	metrics.IncS3UploadEvent("refined", SERVICE_NAME)
	fmt.Printf("uploaded refined csv bucket=%s key=%s bytes=%d\n", bucket, key, len(content))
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

func buildRefinedObjectKey(sourceKey string) string {
	if strings.HasPrefix(sourceKey, "raw/") {
		return "refined/" + strings.TrimPrefix(sourceKey, "raw/")
	}
	return path.Join("refined", path.Base(sourceKey))
}
