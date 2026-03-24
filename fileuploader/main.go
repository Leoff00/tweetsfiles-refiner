package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/leoff00/tweetsfilter/internal/observability"
)

type App struct {
	s3Client        *s3.Client
	s3PresignClient *s3.PresignClient
	bucket          string
	region          string
	metrics         *observability.Metrics
}

type PresignResponse struct {
	FileName    string `json:"file_name"`
	Bucket      string `json:"bucket"`
	Key         string `json:"key"`
	Method      string `json:"method"`
	UploadURL   string `json:"upload_url"`
	ExpiresIn   int64  `json:"expires_in_seconds"`
	ContentType string `json:"content_type"`
}

type ErrorResponse struct {
	Error string `json:"error"`
}

const (
	S3_BUCKET_NAME = "csv-files"
	REGION         = "us-east-1"
	ENDPOINT       = "http://localhost:4566"
)

func RequestResponseLogger(logger *slog.Logger) echo.MiddlewareFunc {
	return middleware.RequestLoggerWithConfig(middleware.RequestLoggerConfig{
		LogMethod: true,
		LogHost:   true,
		LogURI:    true,
		LogStatus: true,

		// Optional, but useful if you want the status after Echo's error handler runs.
		HandleError: true,

		LogValuesFunc: func(c echo.Context, v middleware.RequestLoggerValues) error {
			attrs := []any{
				"method", v.Method,
				"uri", v.URI,
				"host", v.Host,
				"status", v.Status,
			}

			switch {
			case v.Status >= 500:
				logger.Error("http request", attrs...)
			case v.Status >= 400:
				logger.Warn("http request", attrs...)
			default:
				logger.Info("http request", attrs...)
			}

			return nil
		},
	})
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	ctx := context.Background()
	cfg, err := awsconfig.LoadDefaultConfig(
		ctx,
		awsconfig.WithRegion(REGION),
		awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider("test", "test", ""),
		),
	)
	if err != nil {
		panic(fmt.Errorf("failed to load aws config: %w", err))
	}

	s3Client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.UsePathStyle = true
		o.BaseEndpoint = aws.String(ENDPOINT)
	})

	app := &App{
		s3Client:        s3Client,
		s3PresignClient: s3.NewPresignClient(s3Client),
		bucket:          S3_BUCKET_NAME,
		region:          REGION,
		metrics:         observability.NewMetrics(),
	}

	observability.StartS3ObjectCountCollector(ctx, s3Client, app.metrics, S3_BUCKET_NAME, "raw/", "raw", "file_uploader", 30*time.Second)

	e := echo.New()
	e.HideBanner = true
	e.Use(RequestResponseLogger(logger))
	e.Use(middleware.Recover())

	e.GET("/health", app.healthHandler)
	e.GET("/metrics", echo.WrapHandler(app.metrics.Handler()))
	e.GET("/presign-upload", app.presignUploadHandler)

	addr := ":8080"
	e.Logger.Infof("server running on %s", addr)
	e.Logger.Infof("bucket=%s region=%s localstack=%s", S3_BUCKET_NAME, REGION, ENDPOINT)

	if err := e.Start(addr); err != nil && err != http.ErrServerClosed {
		e.Logger.Fatal(err)
	}
}

func (a *App) healthHandler(c echo.Context) error {
	return c.JSON(http.StatusOK, map[string]string{
		"status": "ok",
	})
}

func (a *App) presignUploadHandler(c echo.Context) error {
	fileName := strings.TrimSpace(c.QueryParam("file_name"))
	if fileName == "" {
		return c.JSON(http.StatusBadRequest, ErrorResponse{
			Error: "file_name is required",
		})
	}

	contentType := strings.TrimSpace(c.QueryParam("content_type"))
	if contentType == "" {
		contentType = "text/csv"
	}

	if !isCSV(fileName, contentType) {
		return c.JSON(http.StatusBadRequest, ErrorResponse{
			Error: "only csv files are allowed",
		})
	}

	key := buildObjectKey(fileName)

	ctx, cancel := context.WithTimeout(c.Request().Context(), 10*time.Second)
	defer cancel()

	req, err := a.s3PresignClient.PresignPutObject(
		ctx,
		&s3.PutObjectInput{
			Bucket:      aws.String(a.bucket),
			Key:         aws.String(key),
			ContentType: aws.String(contentType),
		},
		s3.WithPresignExpires(15*time.Minute),
	)
	if err != nil {
		return c.JSON(http.StatusInternalServerError, ErrorResponse{
			Error: fmt.Sprintf("failed to presign url: %v", err),
		})
	}

	resp := PresignResponse{
		FileName:    fileName,
		Bucket:      a.bucket,
		Key:         key,
		Method:      http.MethodPut,
		UploadURL:   strings.ReplaceAll(req.URL, "%2F", "/"),
		ExpiresIn:   int64((15 * time.Minute).Seconds()),
		ContentType: contentType,
	}

	a.metrics.IncPresignedRequest("file_uploader")

	return c.JSON(http.StatusOK, resp)
}

func buildObjectKey(fileName string) string {
	safeName := path.Base(fileName)
	timestamp := time.Now().UTC().Format("20060102T150405Z")
	return fmt.Sprintf("raw/%s-%s", timestamp, safeName)
}

func isCSV(fileName, contentType string) bool {
	if strings.HasSuffix(strings.ToLower(fileName), ".csv") {
		return true
	}
	return strings.EqualFold(contentType, "text/csv")
}
