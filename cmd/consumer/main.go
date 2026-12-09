package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type config struct {
	mqURL          string
	mqUser         string
	mqPassword     string
	lokiURL        string
	metricsAddr    string
	workers        int
	maxConsume     int64
	continuous     bool
	milestoneEvery int64
	holdSeconds    int
}

type lokiPushPayload struct {
	Streams []lokiStream `json:"streams"`
}

type lokiStream struct {
	Stream map[string]string `json:"stream"`
	Values [][2]string       `json:"values"`
}

var (
	messagesConsumed = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "ibmmq_consumer_messages_consumed_total",
		Help: "Total number of messages consumed from IBM MQ.",
	})
	messagesFailed = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "ibmmq_consumer_messages_failed_total",
		Help: "Total number of failed IBM MQ REST GET attempts.",
	})
	fraudFlagged = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "ibmmq_consumer_fraud_flagged_total",
		Help: "Total number of consumed financial transactions flagged as fraud (Class=1 or isFraud=1).",
	})
	getDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "ibmmq_consumer_get_duration_seconds",
		Help:    "Histogram of IBM MQ REST GET durations in seconds.",
		Buckets: []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0},
	})
)

func init() {
	prometheus.MustRegister(messagesConsumed, messagesFailed, fraudFlagged, getDuration)
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envIntOrDefault(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		log.Fatalf("invalid integer for %s=%q: %v", key, v, err)
	}
	return n
}

func envBoolOrDefault(key string, fallback bool) bool {
	v := strings.TrimSpace(strings.ToLower(os.Getenv(key)))
	if v == "" {
		return fallback
	}
	return v == "1" || v == "true" || v == "yes"
}

func loadConfig() config {
	return config{
		mqURL:          envOrDefault("MQ_URL", "https://localhost:9443/ibmmq/rest/v2/messaging/qmgr/QM1/queue/APP.PAYMENTS.IN/message"),
		mqUser:         envOrDefault("MQ_USER", "app"),
		mqPassword:     envOrDefault("MQ_PASSWORD", "passw0rd"),
		lokiURL:        envOrDefault("LOKI_URL", "http://localhost:3100/loki/api/v1/push"),
		metricsAddr:    envOrDefault("METRICS_ADDR", ":8081"),
		workers:        envIntOrDefault("WORKERS", 16),
		maxConsume:     int64(envIntOrDefault("MAX_CONSUME", 0)),
		continuous:     envBoolOrDefault("CONTINUOUS", false),
		milestoneEvery: int64(envIntOrDefault("MILESTONE_EVERY", 200)),
		holdSeconds:    envIntOrDefault("HOLD_SECONDS", 18),
	}
}

func newHTTPClient(poolSize int, insecureTLS bool, timeout time.Duration) *http.Client {
	transport := &http.Transport{
		MaxIdleConns:        poolSize * 2,
		MaxIdleConnsPerHost: poolSize * 2,
		MaxConnsPerHost:     poolSize * 2,
		IdleConnTimeout:     90 * time.Second,
		TLSClientConfig:     &tls.Config{InsecureSkipVerify: insecureTLS},
	}
	return &http.Client{
		Transport: transport,
		Timeout:   timeout,
	}
}

func pushLokiLog(client *http.Client, lokiURL string, fields map[string]any) {
	lineBytes, err := json.Marshal(fields)
	if err != nil {
		return
	}
	payload := lokiPushPayload{
		Streams: []lokiStream{{
			Stream: map[string]string{
				"job":     "ibmmq-consumer",
				"service": "go-mq-consumer",
			},
			Values: [][2]string{{strconv.FormatInt(time.Now().UnixNano(), 10), string(lineBytes)}},
		}},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, lokiURL, bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		log.Printf("loki push failed: %v", err)
		return
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
}

func consumeOne(ctx context.Context, client *http.Client, cfg config) (payload []byte, empty bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, cfg.mqURL, nil)
	if err != nil {
		return nil, false, err
	}
	req.SetBasicAuth(cfg.mqUser, cfg.mqPassword)
	req.Header.Set("ibm-mq-rest-csrf-token", "blank")

	start := time.Now()
	resp, err := client.Do(req)
	getDuration.Observe(time.Since(start).Seconds())
	if err != nil {
		return nil, false, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNoContent {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil, true, nil
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	_, _ = io.Copy(io.Discard, resp.Body)
	if readErr != nil {
		return nil, false, readErr
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, false, fmt.Errorf("status %d: %s", resp.StatusCode, string(body))
	}
	return body, false, nil
}

func isFraudPayload(raw []byte) bool {
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		return false
	}
	for _, key := range []string{"Class", "isFraud"} {
		if v, ok := fields[key]; ok {
			s := strings.TrimSpace(fmt.Sprint(v))
			if s == "1" || s == "true" {
				return true
			}
		}
	}
	return false
}

func startMetricsServer(addr string) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("metrics server error: %v", err)
		}
	}()
	return srv
}

func main() {
	cfg := loadConfig()
	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	workCtx, cancelWork := context.WithCancel(sigCtx)
	defer cancelWork()

	srv := startMetricsServer(cfg.metricsAddr)
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	mqClient := newHTTPClient(cfg.workers, true, 15*time.Second)
	lokiClient := newHTTPClient(4, false, 5*time.Second)

	log.Printf("Starting IBM MQ consumer: workers=%d max_consume=%d continuous=%v source=%s metrics=%s",
		cfg.workers, cfg.maxConsume, cfg.continuous, cfg.mqURL, cfg.metricsAddr)
	pushLokiLog(lokiClient, cfg.lokiURL, map[string]any{
		"level":       "info",
		"event":       "consumer_started",
		"workers":     cfg.workers,
		"max_consume": cfg.maxConsume,
		"continuous":  cfg.continuous,
		"queue":       "APP.PAYMENTS.IN",
	})

	var consumedCount atomic.Int64
	var failedCount atomic.Int64
	var fraudCount atomic.Int64
	var errLogs atomic.Int32
	startTime := time.Now()

	var wg sync.WaitGroup
	for i := 0; i < cfg.workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if workCtx.Err() != nil {
					return
				}
				if cfg.maxConsume > 0 && consumedCount.Load() >= cfg.maxConsume {
					cancelWork()
					return
				}

				body, empty, err := consumeOne(workCtx, mqClient, cfg)
				if err != nil {
					if errors.Is(err, context.Canceled) {
						return
					}
					messagesFailed.Inc()
					failedCount.Add(1)
					if errLogs.Add(1) <= 5 {
						log.Printf("MQ get error: %v", err)
					}
					continue
				}
				if empty {
					if !cfg.continuous {
						return
					}
					select {
					case <-workCtx.Done():
						return
					case <-time.After(300 * time.Millisecond):
						continue
					}
				}

				messagesConsumed.Inc()
				n := consumedCount.Add(1)
				if isFraudPayload(body) {
					fraudFlagged.Inc()
					fraudCount.Add(1)
				}
				if cfg.maxConsume > 0 && n >= cfg.maxConsume {
					cancelWork()
				}
				if cfg.milestoneEvery > 0 && n%cfg.milestoneEvery == 0 {
					elapsed := time.Since(startTime).Seconds()
					rate := float64(n) / elapsed
					log.Printf("Consumed milestone: consumed=%d fraud_flagged=%d failed=%d elapsed=%.2fs rate=%.1f msg/s",
						n, fraudCount.Load(), failedCount.Load(), elapsed, rate)
					pushLokiLog(lokiClient, cfg.lokiURL, map[string]any{
						"level":         "info",
						"event":         "consumer_milestone",
						"consumed":      n,
						"fraud_flagged": fraudCount.Load(),
						"failed":        failedCount.Load(),
						"elapsed_sec":   elapsed,
						"rate_msg_s":    rate,
					})
				}
			}
		}()
	}

	wg.Wait()

	elapsed := time.Since(startTime).Seconds()
	consumed := consumedCount.Load()
	fraud := fraudCount.Load()
	failed := failedCount.Load()
	rate := 0.0
	if elapsed > 0 {
		rate = float64(consumed) / elapsed
	}

	log.Printf("Consumer finished: consumed=%d fraud_flagged=%d failed=%d elapsed=%.2fs throughput=%.1f msg/s",
		consumed, fraud, failed, elapsed, rate)
	pushLokiLog(lokiClient, cfg.lokiURL, map[string]any{
		"level":         "info",
		"event":         "consumer_completed",
		"consumed":      consumed,
		"fraud_flagged": fraud,
		"failed":        failed,
		"elapsed_sec":   elapsed,
		"rate_msg_s":    rate,
	})

	if cfg.holdSeconds > 0 && sigCtx.Err() == nil {
		log.Printf("Holding %s/metrics open for %ds so Prometheus scrapes final consumer totals...", cfg.metricsAddr, cfg.holdSeconds)
		select {
		case <-sigCtx.Done():
		case <-time.After(time.Duration(cfg.holdSeconds) * time.Second):
		}
	}
}
