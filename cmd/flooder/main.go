package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime"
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
	csvPath        string
	mqURL          string
	mqUser         string
	mqPassword     string
	lokiURL        string
	metricsAddr    string
	workers        int
	maxRows        int
	milestoneEvery int64
	holdSeconds    int
	oomMode        bool
	oomLimitMB     int
}

type lokiPushPayload struct {
	Streams []lokiStream `json:"streams"`
}

type lokiStream struct {
	Stream map[string]string `json:"stream"`
	Values [][2]string       `json:"values"`
}

var (
	messagesSent = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "ibmmq_flood_messages_sent_total",
		Help: "Total number of messages successfully put to IBM MQ.",
	})
	messagesFailed = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "ibmmq_flood_messages_failed_total",
		Help: "Total number of messages that failed to put to IBM MQ.",
	})
	putDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "ibmmq_flood_put_duration_seconds",
		Help:    "Histogram of IBM MQ REST PUT request durations in seconds.",
		Buckets: []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0},
	})
	heapAllocBytes = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "ibmmq_flood_heap_alloc_bytes",
		Help: "Current Go heap allocated bytes observed during MQ flooding.",
	})
	oomEvents = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "ibmmq_flood_oom_events_total",
		Help: "Total number of out-of-memory exceptions triggered during load testing.",
	})
)

func init() {
	prometheus.MustRegister(messagesSent, messagesFailed, putDuration, heapAllocBytes, oomEvents)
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
		csvPath:        envOrDefault("CSV_PATH", "../../datasets/financial_transactions_payload.csv"),
		mqURL:          envOrDefault("MQ_URL", "https://localhost:9443/ibmmq/rest/v2/messaging/qmgr/QM1/queue/APP.PAYMENTS.IN/message"),
		mqUser:         envOrDefault("MQ_USER", "app"),
		mqPassword:     envOrDefault("MQ_PASSWORD", "passw0rd"),
		lokiURL:        envOrDefault("LOKI_URL", "http://localhost:3100/loki/api/v1/push"),
		metricsAddr:    envOrDefault("METRICS_ADDR", ":8080"),
		workers:        envIntOrDefault("WORKERS", 32),
		maxRows:        envIntOrDefault("MAX_ROWS", 0),
		milestoneEvery: int64(envIntOrDefault("MILESTONE_EVERY", 5000)),
		holdSeconds:    envIntOrDefault("HOLD_SECONDS", 20),
		oomMode:        envBoolOrDefault("OOM_MODE", false),
		oomLimitMB:     envIntOrDefault("OOM_LIMIT_MB", 64),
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
		log.Printf("loki marshal error: %v", err)
		return
	}
	payload := lokiPushPayload{
		Streams: []lokiStream{
			{
				Stream: map[string]string{
					"job":     "ibmmq-flooder",
					"service": "go-mq-flooder",
				},
				Values: [][2]string{
					{strconv.FormatInt(time.Now().UnixNano(), 10), string(lineBytes)},
				},
			},
		},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		log.Printf("loki payload marshal error: %v", err)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, lokiURL, bytes.NewReader(body))
	if err != nil {
		log.Printf("loki request build error: %v", err)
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
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		log.Printf("loki push returned status %d", resp.StatusCode)
	}
}

func streamCSV(ctx context.Context, path string, maxRows int, jobs chan<- []byte) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, fmt.Errorf("open csv %s: %w", path, err)
	}
	defer f.Close()

	reader := csv.NewReader(f)
	headers, err := reader.Read()
	if err != nil {
		return 0, fmt.Errorf("read csv header: %w", err)
	}

	rowMap := make(map[string]string, len(headers))
	count := 0

	for {
		if maxRows > 0 && count >= maxRows {
			break
		}
		record, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return count, fmt.Errorf("read csv row %d: %w", count+1, err)
		}

		for i, col := range headers {
			if i < len(record) {
				rowMap[col] = record[i]
			} else {
				rowMap[col] = ""
			}
		}

		payload, err := json.Marshal(rowMap)
		if err != nil {
			return count, fmt.Errorf("marshal row %d: %w", count+1, err)
		}

		select {
		case <-ctx.Done():
			return count, ctx.Err()
		case jobs <- payload:
			count++
		}
	}
	return count, nil
}

func putMessage(ctx context.Context, client *http.Client, cfg config, payload []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.mqURL, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.SetBasicAuth(cfg.mqUser, cfg.mqPassword)
	req.Header.Set("ibm-mq-rest-csrf-token", "blank")
	req.Header.Set("Content-Type", "text/plain;charset=utf-8")

	start := time.Now()
	resp, err := client.Do(req)
	putDuration.Observe(time.Since(start).Seconds())
	if err != nil {
		return err
	}
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("status %d: %s", resp.StatusCode, string(respBody))
	}
	return nil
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

func loadCSVIntoMemory(ctx context.Context, path string, maxRows int, jobs chan<- []byte) (int, [][]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, nil, fmt.Errorf("open csv %s: %w", path, err)
	}
	defer f.Close()

	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		return 0, nil, fmt.Errorf("readall csv %s: %w", path, err)
	}
	if len(rows) < 2 {
		return 0, nil, nil
	}

	headers := rows[0]
	dataRows := rows[1:]
	if maxRows > 0 && maxRows < len(dataRows) {
		dataRows = dataRows[:maxRows]
	}

	retained := make([][]byte, 0, len(dataRows))
	for idx, record := range dataRows {
		rowMap := make(map[string]string, len(headers))
		for i, col := range headers {
			if i < len(record) {
				rowMap[col] = record[i]
			} else {
				rowMap[col] = ""
			}
		}
		payload, err := json.Marshal(rowMap)
		if err != nil {
			return idx, retained, fmt.Errorf("marshal row %d: %w", idx+1, err)
		}
		retained = append(retained, payload)

		select {
		case <-ctx.Done():
			return idx, retained, ctx.Err()
		case jobs <- payload:
		}
	}
	return len(retained), retained, nil
}

func startMemoryMonitor(ctx context.Context, cfg config, lokiClient *http.Client, sentCount *atomic.Int64, cancelFlood context.CancelFunc, oomTriggered *atomic.Bool) {
	limitBytes := uint64(cfg.oomLimitMB) * 1024 * 1024
	go func() {
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				var ms runtime.MemStats
				runtime.ReadMemStats(&ms)
				heapAllocBytes.Set(float64(ms.HeapAlloc))
				if cfg.oomMode && limitBytes > 0 && ms.HeapAlloc >= limitBytes && oomTriggered.CompareAndSwap(false, true) {
					oomEvents.Inc()
					heapMB := float64(ms.HeapAlloc) / (1024 * 1024)
					log.Printf("OUT OF MEMORY EXCEPTION: heap=%.2f MiB exceeded limit=%d MiB (sent=%d)", heapMB, cfg.oomLimitMB, sentCount.Load())
					pushLokiLog(lokiClient, cfg.lokiURL, map[string]any{
						"level":       "error",
						"event":       "oom_exception",
						"error":       "OutOfMemoryException: heap allocation exceeded configured limit",
						"heap_mb":     heapMB,
						"limit_mb":    cfg.oomLimitMB,
						"sent":        sentCount.Load(),
						"queue":       "APP.PAYMENTS.IN",
					})
					cancelFlood()
					return
				}
			}
		}
	}()
}

func run() int {
	cfg := loadConfig()
	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	floodCtx, cancelFlood := context.WithCancel(sigCtx)
	defer cancelFlood()

	srv := startMetricsServer(cfg.metricsAddr)
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	mqClient := newHTTPClient(cfg.workers, true, 15*time.Second)
	lokiClient := newHTTPClient(4, false, 5*time.Second)

	log.Printf("Starting IBM MQ flooder: workers=%d max_rows=%d oom_mode=%v oom_limit_mb=%d csv=%s target=%s metrics=%s",
		cfg.workers, cfg.maxRows, cfg.oomMode, cfg.oomLimitMB, cfg.csvPath, cfg.mqURL, cfg.metricsAddr)
	pushLokiLog(lokiClient, cfg.lokiURL, map[string]any{
		"level":        "info",
		"event":        "flood_started",
		"workers":      cfg.workers,
		"max_rows":     cfg.maxRows,
		"oom_mode":     cfg.oomMode,
		"oom_limit_mb": cfg.oomLimitMB,
		"queue":        "APP.PAYMENTS.IN",
	})

	jobs := make(chan []byte, cfg.workers*4)
	var sentCount atomic.Int64
	var failCount atomic.Int64
	var errLogs atomic.Int32
	var oomTriggered atomic.Bool
	var leakMu sync.Mutex
	var leakStore [][]byte
	startTime := time.Now()

	startMemoryMonitor(floodCtx, cfg, lokiClient, &sentCount, cancelFlood, &oomTriggered)

	var wg sync.WaitGroup
	for i := 0; i < cfg.workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-floodCtx.Done():
					return
				case payload, ok := <-jobs:
					if !ok {
						return
					}
					if cfg.oomMode {
						// Intentionally retain a 512 KiB allocation per put to simulate unbounded heap growth.
						chunk := make([]byte, 512*1024)
						copy(chunk, payload)
						leakMu.Lock()
						leakStore = append(leakStore, chunk)
						leakMu.Unlock()
					}
					if err := putMessage(floodCtx, mqClient, cfg, payload); err != nil {
						if errors.Is(err, context.Canceled) {
							return
						}
						messagesFailed.Inc()
						fn := failCount.Add(1)
						if errLogs.Add(1) <= 5 {
							log.Printf("MQ put error: %v", err)
						}
						if fn == 1 {
							pushLokiLog(lokiClient, cfg.lokiURL, map[string]any{
								"level":  "error",
								"event":  "mq_put_failed",
								"error":  err.Error(),
								"sent":   sentCount.Load(),
								"failed": fn,
								"queue":  "APP.PAYMENTS.IN",
							})
						}
						continue
					}
					messagesSent.Inc()
					n := sentCount.Add(1)
					if cfg.milestoneEvery > 0 && n%cfg.milestoneEvery == 0 {
						elapsed := time.Since(startTime).Seconds()
						rate := float64(n) / elapsed
						log.Printf("Milestone: sent=%d failed=%d elapsed=%.2fs rate=%.1f msg/s",
							n, failCount.Load(), elapsed, rate)
						pushLokiLog(lokiClient, cfg.lokiURL, map[string]any{
							"level":       "info",
							"event":       "batch_milestone",
							"sent":        n,
							"failed":      failCount.Load(),
							"elapsed_sec": elapsed,
							"rate_msg_s":  rate,
						})
					}
				}
			}
		}()
	}

	var dispatched int
	var streamErr error
	if cfg.oomMode {
		var retained [][]byte
		dispatched, retained, streamErr = loadCSVIntoMemory(floodCtx, cfg.csvPath, cfg.maxRows, jobs)
		_ = retained // Keep full CSV payload slice pinned in heap during OOM test.
	} else {
		dispatched, streamErr = streamCSV(floodCtx, cfg.csvPath, cfg.maxRows, jobs)
	}
	close(jobs)
	wg.Wait()

	if streamErr != nil && !errors.Is(streamErr, context.Canceled) {
		log.Fatalf("CSV load failed after %d rows: %v", dispatched, streamErr)
	}

	elapsed := time.Since(startTime).Seconds()
	sent := sentCount.Load()
	failed := failCount.Load()
	rate := 0.0
	if elapsed > 0 {
		rate = float64(sent) / elapsed
	}

	if oomTriggered.Load() {
		log.Printf("Flood aborted due to OOM: dispatched=%d sent=%d failed=%d elapsed=%.2fs",
			dispatched, sent, failed, elapsed)
	} else {
		log.Printf("Flood completed: dispatched=%d sent=%d failed=%d elapsed=%.2fs throughput=%.1f msg/s",
			dispatched, sent, failed, elapsed, rate)
		pushLokiLog(lokiClient, cfg.lokiURL, map[string]any{
			"level":       "info",
			"event":       "flood_completed",
			"dispatched":  dispatched,
			"sent":        sent,
			"failed":      failed,
			"elapsed_sec": elapsed,
			"rate_msg_s":  rate,
		})
	}

	if cfg.holdSeconds > 0 && sigCtx.Err() == nil {
		log.Printf("Holding %s/metrics open for %ds so Prometheus scrapes final totals...", cfg.metricsAddr, cfg.holdSeconds)
		select {
		case <-sigCtx.Done():
		case <-time.After(time.Duration(cfg.holdSeconds) * time.Second):
		}
	}

	if oomTriggered.Load() {
		return 137
	}
	return 0
}

func main() {
	os.Exit(run())
}
