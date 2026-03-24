package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/leoff00/tweetsfilter/internal/observability"
)

const (
	SERVICE_NAME             = "file_metadata"
	S3_BUCKET_NAME           = "csv-files"
	METRICS_ADDR             = ":2113"
	REGION                   = "us-east-1"
	ENDPOINT                 = "http://localhost:4566"
	QUEUE_URL                = "http://sqs.us-east-1.localhost.localstack.cloud:4566/000000000000/sqs-file-metadata-consumer"
	IDEMPOTENCY_TABLE        = "ddb-file-metadata-idempotency"
	VISIBILITY_TIMEOUT_SECS  = int32(300)
	IDEMPOTENCY_LOCK_SECONDS = 330
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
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

	sqsClient := sqs.NewFromConfig(cfg, func(o *sqs.Options) {
		o.BaseEndpoint = aws.String(ENDPOINT)
	})

	dynamoClient := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
		o.BaseEndpoint = aws.String(ENDPOINT)
	})

	s3Client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.UsePathStyle = true
		o.BaseEndpoint = aws.String(ENDPOINT)
	})

	store := newIdempotencyStore(dynamoClient, IDEMPOTENCY_TABLE, time.Duration(IDEMPOTENCY_LOCK_SECONDS)*time.Second)
	metrics := observability.NewMetrics()
	metrics.StartServer(ctx, METRICS_ADDR)
	observability.StartS3ObjectCountCollector(ctx, s3Client, metrics, S3_BUCKET_NAME, "metadata/", "metadata", SERVICE_NAME, 30*time.Second)

	log.Println("Begin listening for new events of s3...")
	for {
		select {
		case <-ctx.Done():
			log.Println("Shutdown consumer...")
			return
		default:
		}

		output, err := sqsClient.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl:            aws.String(QUEUE_URL),
			MaxNumberOfMessages: 1,
			WaitTimeSeconds:     20,
			VisibilityTimeout:   VISIBILITY_TIMEOUT_SECS,
		})

		if err != nil {
			log.Printf("error during receive messages: %v", err)
			continue
		}

		if len(output.Messages) == 0 {
			continue
		}

		for _, msg := range output.Messages {
			if err := handleMessage(ctx, sqsClient, s3Client, store, metrics, msg); err != nil {
				log.Printf("failed to handle metadata message id=%s: %v", aws.ToString(msg.MessageId), err)
			}
		}
	}
}
