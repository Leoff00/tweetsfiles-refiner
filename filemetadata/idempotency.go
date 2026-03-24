package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamotypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/leoff00/tweetsfilter/internal/observability"
)

type fileUploadedEvent struct {
	EventType string `json:"event_type"`
	EventID   string `json:"event_id"`
	FileID    string `json:"file_id"`
	Bucket    string `json:"bucket"`
	Key       string `json:"key"`
}

type s3EventNotification struct {
	Records []struct {
		EventName string `json:"eventName"`
		S3        struct {
			Bucket struct {
				Name string `json:"name"`
			} `json:"bucket"`
			Object struct {
				Key string `json:"key"`
			} `json:"object"`
		} `json:"s3"`
	} `json:"Records"`
}

type claimStatus string

const (
	claimAcquired         claimStatus = "acquired"
	claimAlreadyProcessed claimStatus = "already_processed"
	claimInProgress       claimStatus = "in_progress"

	recordTypeLock      = "LOCK"
	recordTypeProcessed = "PROCESSED"
)

type idempotencyStore struct {
	client    *dynamodb.Client
	tableName string
	lockTTL   time.Duration
}

type lockRecord struct {
	Key                string    `json:"key"`
	RecordType         string    `json:"record_type"`
	MessageID          string    `json:"message_id"`
	Identity           string    `json:"identity"`
	AcquiredAt         time.Time `json:"acquired_at"`
	LeaseExpiresAt     time.Time `json:"lease_expires_at"`
	ExpiresAtUnixEpoch int64     `json:"expires_at"`
}

type processedRecord struct {
	Key         string    `json:"key"`
	RecordType  string    `json:"record_type"`
	MessageID   string    `json:"message_id"`
	Identity    string    `json:"identity"`
	ProcessedAt time.Time `json:"processed_at"`
}

func handleMessage(ctx context.Context, sqsClient *sqs.Client, s3Client *s3.Client, store *idempotencyStore, metrics *observability.Metrics, msg sqstypes.Message) error {
	body := aws.ToString(msg.Body)
	messageID := aws.ToString(msg.MessageId)
	key, identity := buildIdempotencyKey(body)

	log.Printf("metadata message received: id=%s identity=%s", messageID, identity)

	status, err := store.Claim(ctx, key, identity, messageID)
	if err != nil {
		return fmt.Errorf("claim idempotency key: %w", err)
	}

	switch status {
	case claimAlreadyProcessed:
		log.Printf("metadata message id=%s already processed, deleting duplicate from queue", messageID)
		return deleteMessage(ctx, sqsClient, msg)
	case claimInProgress:
		log.Printf("metadata message id=%s is already being processed, keeping it in queue for retry", messageID)
		return nil
	}

	startedAt := time.Now()
	target, err := buildBucketPath(body)
	if err != nil {
		if releaseErr := store.Release(ctx, key); releaseErr != nil {
			log.Printf("failed to release metadata idempotency lock for message id=%s: %v", messageID, releaseErr)
		}
		return fmt.Errorf("build bucket path: %w", err)
	}

	if target == "" {
		if releaseErr := store.Release(ctx, key); releaseErr != nil {
			log.Printf("failed to release metadata idempotency lock for message id=%s: %v", messageID, releaseErr)
		}
		return fmt.Errorf("empty bucket path")
	}

	if err := processMetadataMessage(s3Client, metrics, target); err != nil {
		if releaseErr := store.Release(ctx, key); releaseErr != nil {
			log.Printf("failed to release metadata idempotency lock for message id=%s: %v", messageID, releaseErr)
		}
		return fmt.Errorf("process metadata message: %w", err)
	}

	if err := store.MarkProcessed(ctx, key, identity, messageID); err != nil {
		if releaseErr := store.Release(ctx, key); releaseErr != nil {
			log.Printf("failed to release metadata idempotency lock for message id=%s: %v", messageID, releaseErr)
		}
		return fmt.Errorf("mark metadata message as processed: %w", err)
	}

	if err := deleteMessage(ctx, sqsClient, msg); err != nil {
		return fmt.Errorf("delete processed metadata message: %w", err)
	}

	metrics.IncProcessedFile(SERVICE_NAME)
	metrics.ObserveProcessingDuration(SERVICE_NAME, time.Since(startedAt))
	log.Printf("metadata message id=%s processed successfully", messageID)
	return nil
}

func buildBucketPath(body string) (string, error) {
	event, err := parseEvent(body)
	if err != nil {
		log.Printf("processing raw metadata message body=%s", body)
		return "", nil
	}

	target := fmt.Sprintf("s3://%s/%s", event.Bucket, event.Key)
	log.Printf("refining metadata for event=%s target=%s", firstNonEmpty(event.EventID, event.FileID, "unknown"), target)
	return target, nil
}

func deleteMessage(ctx context.Context, sqsClient *sqs.Client, msg sqstypes.Message) error {
	_, err := sqsClient.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(QUEUE_URL),
		ReceiptHandle: msg.ReceiptHandle,
	})
	return err
}

func parseEvent(body string) (fileUploadedEvent, error) {
	var legacy fileUploadedEvent
	if err := json.Unmarshal([]byte(body), &legacy); err == nil {
		if strings.TrimSpace(legacy.EventID) != "" ||
			strings.TrimSpace(legacy.FileID) != "" ||
			(strings.TrimSpace(legacy.Bucket) != "" && strings.TrimSpace(legacy.Key) != "") {
			return legacy, nil
		}
	}

	var notification s3EventNotification
	if err := json.Unmarshal([]byte(body), &notification); err != nil {
		return fileUploadedEvent{}, err
	}

	if len(notification.Records) == 0 {
		return fileUploadedEvent{}, fmt.Errorf("event does not contain records")
	}

	record := notification.Records[0]
	if strings.TrimSpace(record.S3.Bucket.Name) == "" || strings.TrimSpace(record.S3.Object.Key) == "" {
		return fileUploadedEvent{}, fmt.Errorf("event does not contain s3 bucket/key")
	}

	return fileUploadedEvent{
		EventType: strings.TrimSpace(record.EventName),
		Bucket:    strings.TrimSpace(record.S3.Bucket.Name),
		Key:       decodeS3ObjectKey(record.S3.Object.Key),
	}, nil
}

func buildIdempotencyKey(body string) (string, string) {
	event, err := parseEvent(body)
	if err == nil {
		switch {
		case strings.TrimSpace(event.EventID) != "":
			identity := "event_id:" + strings.TrimSpace(event.EventID)
			return hash(identity), identity
		case strings.TrimSpace(event.FileID) != "":
			identity := "file_id:" + strings.TrimSpace(event.FileID)
			return hash(identity), identity
		case strings.TrimSpace(event.Bucket) != "" && strings.TrimSpace(event.Key) != "":
			identity := fmt.Sprintf("file:%s/%s", strings.TrimSpace(event.Bucket), strings.TrimSpace(event.Key))
			return hash(identity), identity
		}
	}

	identity := "body:" + strings.TrimSpace(body)
	return hash(identity), identity
}

func hash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func newIdempotencyStore(client *dynamodb.Client, tableName string, lockTTL time.Duration) *idempotencyStore {
	return &idempotencyStore{
		client:    client,
		tableName: tableName,
		lockTTL:   lockTTL,
	}
}

func (s *idempotencyStore) Claim(ctx context.Context, key, identity, messageID string) (claimStatus, error) {
	now := time.Now().UTC()

	if err := s.acquireFreshLock(ctx, key, identity, messageID, now); err == nil {
		return claimAcquired, nil
	} else if !isTransactionCanceled(err) {
		return "", err
	}

	if err := s.reacquireStaleLock(ctx, key, identity, messageID, now); err == nil {
		return claimAcquired, nil
	} else if !isTransactionCanceled(err) {
		return "", err
	}

	processed, err := s.recordExists(ctx, key, recordTypeProcessed)
	if err != nil {
		return "", err
	}
	if processed {
		return claimAlreadyProcessed, nil
	}

	if err := s.acquireFreshLock(ctx, key, identity, messageID, time.Now().UTC()); err == nil {
		return claimAcquired, nil
	} else if err != nil && !isTransactionCanceled(err) {
		return "", err
	}

	return claimInProgress, nil
}

func (s *idempotencyStore) MarkProcessed(ctx context.Context, key, identity, messageID string) error {
	record := processedRecord{
		Key:         key,
		RecordType:  recordTypeProcessed,
		MessageID:   messageID,
		Identity:    identity,
		ProcessedAt: time.Now().UTC(),
	}

	_, err := s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []dynamotypes.TransactWriteItem{
			{
				Put: &dynamotypes.Put{
					TableName:           aws.String(s.tableName),
					Item:                s.processedRecordItem(record),
					ConditionExpression: aws.String("attribute_not_exists(idempotency_key) AND attribute_not_exists(record_type)"),
				},
			},
			{
				Delete: &dynamotypes.Delete{
					TableName: aws.String(s.tableName),
					Key:       s.primaryKey(key, recordTypeLock),
				},
			},
		},
	})

	return err
}

func (s *idempotencyStore) Release(ctx context.Context, key string) error {
	_, err := s.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: aws.String(s.tableName),
		Key:       s.primaryKey(key, recordTypeLock),
	})
	return err
}

func (s *idempotencyStore) acquireFreshLock(ctx context.Context, key, identity, messageID string, now time.Time) error {
	record := lockRecord{
		Key:                key,
		RecordType:         recordTypeLock,
		MessageID:          messageID,
		Identity:           identity,
		AcquiredAt:         now,
		LeaseExpiresAt:     now.Add(s.lockTTL),
		ExpiresAtUnixEpoch: now.Add(s.lockTTL).Unix(),
	}

	_, err := s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []dynamotypes.TransactWriteItem{
			{
				ConditionCheck: &dynamotypes.ConditionCheck{
					TableName:           aws.String(s.tableName),
					Key:                 s.primaryKey(key, recordTypeProcessed),
					ConditionExpression: aws.String("attribute_not_exists(idempotency_key)"),
				},
			},
			{
				Put: &dynamotypes.Put{
					TableName:           aws.String(s.tableName),
					Item:                s.lockRecordItem(record),
					ConditionExpression: aws.String("attribute_not_exists(idempotency_key) AND attribute_not_exists(record_type)"),
				},
			},
		},
	})

	return err
}

func (s *idempotencyStore) reacquireStaleLock(ctx context.Context, key, identity, messageID string, now time.Time) error {
	leaseExpiresAt := now.Add(s.lockTTL)

	_, err := s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []dynamotypes.TransactWriteItem{
			{
				ConditionCheck: &dynamotypes.ConditionCheck{
					TableName:           aws.String(s.tableName),
					Key:                 s.primaryKey(key, recordTypeProcessed),
					ConditionExpression: aws.String("attribute_not_exists(idempotency_key)"),
				},
			},
			{
				Update: &dynamotypes.Update{
					TableName:           aws.String(s.tableName),
					Key:                 s.primaryKey(key, recordTypeLock),
					UpdateExpression:    aws.String("SET message_id = :message_id, #identity = :identity, acquired_at = :acquired_at, lease_expires_at = :lease_expires_at, expires_at = :expires_at"),
					ConditionExpression: aws.String("attribute_exists(idempotency_key) AND lease_expires_at <= :now"),
					ExpressionAttributeNames: map[string]string{
						"#identity": "identity",
					},
					ExpressionAttributeValues: map[string]dynamotypes.AttributeValue{
						":message_id":       &dynamotypes.AttributeValueMemberS{Value: messageID},
						":identity":         &dynamotypes.AttributeValueMemberS{Value: identity},
						":acquired_at":      &dynamotypes.AttributeValueMemberS{Value: now.Format(time.RFC3339Nano)},
						":lease_expires_at": &dynamotypes.AttributeValueMemberS{Value: leaseExpiresAt.Format(time.RFC3339Nano)},
						":expires_at":       &dynamotypes.AttributeValueMemberN{Value: fmt.Sprintf("%d", leaseExpiresAt.Unix())},
						":now":              &dynamotypes.AttributeValueMemberS{Value: now.Format(time.RFC3339Nano)},
					},
				},
			},
		},
	})

	return err
}

func (s *idempotencyStore) recordExists(ctx context.Context, key, recordType string) (bool, error) {
	output, err := s.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      aws.String(s.tableName),
		Key:            s.primaryKey(key, recordType),
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return false, err
	}

	return len(output.Item) > 0, nil
}

func (s *idempotencyStore) primaryKey(key, recordType string) map[string]dynamotypes.AttributeValue {
	return map[string]dynamotypes.AttributeValue{
		"idempotency_key": &dynamotypes.AttributeValueMemberS{Value: key},
		"record_type":     &dynamotypes.AttributeValueMemberS{Value: recordType},
	}
}

func (s *idempotencyStore) lockRecordItem(record lockRecord) map[string]dynamotypes.AttributeValue {
	return map[string]dynamotypes.AttributeValue{
		"idempotency_key":  &dynamotypes.AttributeValueMemberS{Value: record.Key},
		"record_type":      &dynamotypes.AttributeValueMemberS{Value: record.RecordType},
		"message_id":       &dynamotypes.AttributeValueMemberS{Value: record.MessageID},
		"identity":         &dynamotypes.AttributeValueMemberS{Value: record.Identity},
		"acquired_at":      &dynamotypes.AttributeValueMemberS{Value: record.AcquiredAt.Format(time.RFC3339Nano)},
		"lease_expires_at": &dynamotypes.AttributeValueMemberS{Value: record.LeaseExpiresAt.Format(time.RFC3339Nano)},
		"expires_at":       &dynamotypes.AttributeValueMemberN{Value: fmt.Sprintf("%d", record.ExpiresAtUnixEpoch)},
	}
}

func (s *idempotencyStore) processedRecordItem(record processedRecord) map[string]dynamotypes.AttributeValue {
	return map[string]dynamotypes.AttributeValue{
		"idempotency_key": &dynamotypes.AttributeValueMemberS{Value: record.Key},
		"record_type":     &dynamotypes.AttributeValueMemberS{Value: record.RecordType},
		"message_id":      &dynamotypes.AttributeValueMemberS{Value: record.MessageID},
		"identity":        &dynamotypes.AttributeValueMemberS{Value: record.Identity},
		"processed_at":    &dynamotypes.AttributeValueMemberS{Value: record.ProcessedAt.Format(time.RFC3339Nano)},
	}
}

func isTransactionCanceled(err error) bool {
	var txnErr *dynamotypes.TransactionCanceledException
	return errors.As(err, &txnErr)
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func decodeS3ObjectKey(value string) string {
	decoded, err := url.QueryUnescape(strings.ReplaceAll(value, "+", "%20"))
	if err != nil {
		return value
	}
	return decoded
}
