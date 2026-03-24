package observability

import (
	"context"
	"log"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	registry *prometheus.Registry

	processedFilesTotal    *prometheus.CounterVec
	csvProcessingDuration  *prometheus.HistogramVec
	s3UploadEventsTotal    *prometheus.CounterVec
	s3ObjectsTotal         *prometheus.GaugeVec
	presignedRequestsTotal *prometheus.CounterVec
}

func NewMetrics() *Metrics {
	registry := prometheus.NewRegistry()

	m := &Metrics{
		registry: registry,
		processedFilesTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "tweetsfilter_files_processed_total",
				Help: "Total de arquivos processados com sucesso por servico.",
			},
			[]string{"service"},
		),
		csvProcessingDuration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "tweetsfilter_csv_processing_duration_seconds",
				Help:    "Duracao do processamento de CSVs por servico.",
				Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60},
			},
			[]string{"service"},
		),
		s3UploadEventsTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "tweetsfilter_s3_upload_events_total",
				Help: "Total de eventos de upload/gravação de objetos S3 por categoria e servico.",
			},
			[]string{"category", "service"},
		),
		s3ObjectsTotal: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "tweetsfilter_s3_objects_total",
				Help: "Quantidade atual de objetos em prefixos monitorados do S3.",
			},
			[]string{"category", "service"},
		),
		presignedRequestsTotal: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "tweetsfilter_presigned_requests_total",
				Help: "Total de requisicoes de presigned URL por servico.",
			},
			[]string{"service"},
		),
	}

	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.processedFilesTotal,
		m.csvProcessingDuration,
		m.s3UploadEventsTotal,
		m.s3ObjectsTotal,
		m.presignedRequestsTotal,
	)

	return m
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *Metrics) StartServer(ctx context.Context, addr string) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", m.Handler())

	server := &http.Server{
		Addr:    addr,
		Handler: mux,
	}

	go func() {
		<-ctx.Done()

		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()

	go func() {
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("metrics server error on %s: %v", addr, err)
		}
	}()
}

func (m *Metrics) IncProcessedFile(service string) {
	m.processedFilesTotal.WithLabelValues(service).Inc()
}

func (m *Metrics) ObserveProcessingDuration(service string, duration time.Duration) {
	m.csvProcessingDuration.WithLabelValues(service).Observe(duration.Seconds())
}

func (m *Metrics) IncS3UploadEvent(category, service string) {
	m.s3UploadEventsTotal.WithLabelValues(category, service).Inc()
}

func (m *Metrics) SetS3ObjectCount(category, service string, value float64) {
	m.s3ObjectsTotal.WithLabelValues(category, service).Set(value)
}

func (m *Metrics) IncPresignedRequest(service string) {
	m.presignedRequestsTotal.WithLabelValues(service).Inc()
}

func StartS3ObjectCountCollector(ctx context.Context, client *s3.Client, metrics *Metrics, bucket, prefix, category, service string, interval time.Duration) {
	collect := func() {
		count, err := countObjects(ctx, client, bucket, prefix)
		if err != nil {
			log.Printf("failed to collect s3 object count for bucket=%s prefix=%s: %v", bucket, prefix, err)
			return
		}
		metrics.SetS3ObjectCount(category, service, float64(count))
	}

	collect()

	ticker := time.NewTicker(interval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				collect()
			}
		}
	}()
}

func countObjects(ctx context.Context, client *s3.Client, bucket, prefix string) (int, error) {
	paginator := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{
		Bucket: aws.String(bucket),
		Prefix: aws.String(prefix),
	})

	total := 0
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return 0, err
		}
		total += len(page.Contents)
	}

	return total, nil
}
