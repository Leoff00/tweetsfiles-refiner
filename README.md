# TweetsFilter

Simple event-driven CSV pipeline using LocalStack, S3, SNS, SQS, DynamoDB, Prometheus, and Grafana.

## Requirements

- Go 1.25+
- Docker and Docker Compose
- Terraform

## Services

- `fileuploader`: generates presigned URLs for CSV uploads
- `filerefiner`: refines CSV headers and stores the refined file in S3
- `filemetadata`: generates CSV metadata and stores it in S3

## Start the project

1. Start infrastructure:

```bash
make run-infra
```

2. Run the apps in separate terminals:

```bash
make file-uploader
make file-refiner
make file-metadata
```

## Upload a CSV

1. Request a presigned URL:

```bash
curl "http://localhost:8080/presign-upload?file_name=bitcoin_tweets_cut.csv"
```

2. Use the returned `upload_url` to upload the file to S3.

3. The pipeline will:
- save the original file under `csv-files/raw/`
- save the refined CSV under `csv-files/refined/`
- save the metadata CSV under `csv-files/metadata/`

## Observability

- Uploader metrics: `http://localhost:8080/metrics`
- Refiner metrics: `http://localhost:2112/metrics`
- Metadata metrics: `http://localhost:2113/metrics`
- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000` (`admin/admin`)

## Notes

- Idempotency is stored in DynamoDB, one table per consumer.
- Duplicate events are ignored after successful processing.
- If Grafana dashboards do not appear, recreate `prometheus` and `grafana` containers.
