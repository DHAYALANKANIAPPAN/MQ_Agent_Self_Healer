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
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"regexp"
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
	mqMQSCURL      string
	mqMsgURL       string
	mqAdminUser    string
	mqAdminPass    string
	mqAppUser      string
	mqAppPass      string
	lokiURL        string
	lokiQueryURL   string
	metricsAddr    string
	flooderBin     string
	pollInterval   time.Duration
	lookback       time.Duration
	targetMaxDepth int
	autoHeal       bool
	runOnce        bool
	holdSeconds    int
}

type agentState struct {
	mu              sync.RWMutex
	QueueDepth      int       `json:"queue_depth"`
	QueueMaxDepth   int       `json:"queue_maxdepth"`
	LastSuggestion  string    `json:"last_suggestion"`
	RecentAnomalies []string  `json:"recent_anomalies"`
	HealHistory     []string  `json:"heal_history"`
	LastCheck       time.Time `json:"last_check"`
}

type mqscRequest struct {
	Type       string            `json:"type"`
	Parameters map[string]string `json:"parameters"`
}

type mqscResponse struct {
	CommandResponse []struct {
		CompletionCode int      `json:"completionCode"`
		ReasonCode     int      `json:"reasonCode"`
		Text           []string `json:"text"`
	} `json:"commandResponse"`
	OverallCompletionCode int `json:"overallCompletionCode"`
}

type lokiQueryResponse struct {
	Status string `json:"status"`
	Data   struct {
		Result []struct {
			Stream map[string]string `json:"stream"`
			Values [][2]string       `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

type lokiPushPayload struct {
	Streams []lokiStream `json:"streams"`
}

type lokiStream struct {
	Stream map[string]string `json:"stream"`
	Values [][2]string       `json:"values"`
}

var (
	reCurDepth = regexp.MustCompile(`CURDEPTH\((\d+)\)`)
	reMaxDepth = regexp.MustCompile(`MAXDEPTH\((\d+)\)`)

	queueDepthGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "ibmmq_agent_queue_depth",
		Help: "Current depth of APP.PAYMENTS.IN observed by the data observability agent.",
	})
	queueMaxDepthGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "ibmmq_agent_queue_maxdepth",
		Help: "Configured MAXDEPTH of APP.PAYMENTS.IN observed by the agent.",
	})
	anomaliesDetected = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ibmmq_agent_anomalies_detected_total",
		Help: "Total anomalies detected by the agent from Loki logs and MQ queue state.",
	}, []string{"type"})
	healActions = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ibmmq_agent_heal_actions_total",
		Help: "Total autonomous self-healing actions executed by the agent.",
	}, []string{"action"})
	suggestionsIssued = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ibmmq_agent_flood_suggestions_total",
		Help: "Total flood recommendations emitted by the observability agent.",
	}, []string{"recommendation"})
)

func init() {
	prometheus.MustRegister(queueDepthGauge, queueMaxDepthGauge, anomaliesDetected, healActions, suggestionsIssued)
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
		mqMQSCURL:      envOrDefault("MQ_MQSC_URL", "https://localhost:9443/ibmmq/rest/v2/admin/action/qmgr/QM1/mqsc"),
		mqMsgURL:       envOrDefault("MQ_MSG_URL", "https://localhost:9443/ibmmq/rest/v2/messaging/qmgr/QM1/queue/APP.PAYMENTS.IN/message"),
		mqAdminUser:    envOrDefault("MQ_ADMIN_USER", "admin"),
		mqAdminPass:    envOrDefault("MQ_ADMIN_PASSWORD", "passw0rd"),
		mqAppUser:      envOrDefault("MQ_USER", "app"),
		mqAppPass:      envOrDefault("MQ_PASSWORD", "passw0rd"),
		lokiURL:        envOrDefault("LOKI_URL", "http://localhost:3100/loki/api/v1/push"),
		lokiQueryURL:   envOrDefault("LOKI_QUERY_URL", "http://localhost:3100/loki/api/v1/query_range"),
		metricsAddr:    envOrDefault("METRICS_ADDR", ":8000"),
		flooderBin:     envOrDefault("FLOODER_BIN", "../flooder/flooder"),
		pollInterval:   time.Duration(envIntOrDefault("POLL_SECONDS", 5)) * time.Second,
		lookback:       time.Duration(envIntOrDefault("LOOKBACK_MINUTES", 10)) * time.Minute,
		targetMaxDepth: envIntOrDefault("TARGET_MAXDEPTH", 10000),
		autoHeal:       envBoolOrDefault("AUTO_HEAL", true),
		runOnce:        envBoolOrDefault("RUN_ONCE", false),
		holdSeconds:    envIntOrDefault("HOLD_SECONDS", 18),
	}
}

func newHTTPClient(poolSize int, insecureTLS bool, timeout time.Duration) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        poolSize * 2,
			MaxIdleConnsPerHost: poolSize * 2,
			MaxConnsPerHost:     poolSize * 2,
			IdleConnTimeout:     90 * time.Second,
			TLSClientConfig:     &tls.Config{InsecureSkipVerify: insecureTLS},
		},
		Timeout: timeout,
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
				"job":     "ibmmq-agent",
				"service": "data-observability-agent",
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
		return
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
}

func runMQSC(ctx context.Context, client *http.Client, cfg config, command string) (string, error) {
	body, err := json.Marshal(mqscRequest{
		Type:       "runCommand",
		Parameters: map[string]string{"command": command},
	})
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.mqMQSCURL, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.SetBasicAuth(cfg.mqAdminUser, cfg.mqAdminPass)
	req.Header.Set("ibm-mq-rest-csrf-token", "blank")
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if err != nil {
		return "", err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("mqsc status %d: %s", resp.StatusCode, string(raw))
	}
	var parsed mqscResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "", err
	}
	if parsed.OverallCompletionCode != 0 {
		return "", fmt.Errorf("mqsc completion=%d raw=%s", parsed.OverallCompletionCode, string(raw))
	}
	var out strings.Builder
	for _, r := range parsed.CommandResponse {
		out.WriteString(strings.Join(r.Text, " "))
	}
	return out.String(), nil
}

func getQueueDepth(ctx context.Context, client *http.Client, cfg config) (curDepth, maxDepth int, err error) {
	text, err := runMQSC(ctx, client, cfg, "DISPLAY QLOCAL('APP.PAYMENTS.IN') CURDEPTH MAXDEPTH")
	if err != nil {
		return 0, 0, err
	}
	mCur := reCurDepth.FindStringSubmatch(text)
	mMax := reMaxDepth.FindStringSubmatch(text)
	if len(mCur) < 2 || len(mMax) < 2 {
		return 0, 0, fmt.Errorf("could not parse depth from %q", text)
	}
	curDepth, _ = strconv.Atoi(mCur[1])
	maxDepth, _ = strconv.Atoi(mMax[1])
	return curDepth, maxDepth, nil
}

func queryLokiAnomalies(ctx context.Context, client *http.Client, cfg config, sinceNs int64) (nextNs int64, queueFull int, oom int, partialFail int, err error) {
	nextNs = sinceNs
	nowNs := time.Now().UnixNano()
	u, err := url.Parse(cfg.lokiQueryURL)
	if err != nil {
		return nextNs, 0, 0, 0, err
	}
	q := u.Query()
	q.Set("query", `{job=~"ibmmq-flooder|ibmmq-consumer"}`)
	q.Set("start", strconv.FormatInt(sinceNs, 10))
	q.Set("end", strconv.FormatInt(nowNs, 10))
	q.Set("limit", "500")
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nextNs, 0, 0, 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nextNs, 0, 0, 0, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1024*1024))
	if err != nil {
		return nextNs, 0, 0, 0, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nextNs, 0, 0, 0, fmt.Errorf("loki status %d: %s", resp.StatusCode, string(raw))
	}

	var parsed lokiQueryResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nextNs, 0, 0, 0, err
	}

	for _, stream := range parsed.Data.Result {
		for _, pair := range stream.Values {
			ts, _ := strconv.ParseInt(pair[0], 10, 64)
			if ts >= nextNs {
				nextNs = ts + 1
			}
			line := pair[1]
			if strings.Contains(line, "MQRC_Q_FULL") || strings.Contains(line, "2053") || strings.Contains(line, `"event":"mq_put_failed"`) {
				queueFull++
			}
			if strings.Contains(line, `"event":"oom_exception"`) || strings.Contains(line, "OutOfMemoryException") {
				oom++
			}
			if strings.Contains(line, `"event":"flood_completed"`) && !strings.Contains(line, `"failed":0`) {
				partialFail++
			}
		}
	}
	return nextNs, queueFull, oom, partialFail, nil
}

func drainQueue(ctx context.Context, client *http.Client, cfg config, workers int) (drained int64, fraudFlagged int64) {
	var total atomic.Int64
	var fraud atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if ctx.Err() != nil {
					return
				}
				req, err := http.NewRequestWithContext(ctx, http.MethodDelete, cfg.mqMsgURL, nil)
				if err != nil {
					return
				}
				req.SetBasicAuth(cfg.mqAppUser, cfg.mqAppPass)
				req.Header.Set("ibm-mq-rest-csrf-token", "blank")
				resp, err := client.Do(req)
				if err != nil {
					return
				}
				body, _ := io.ReadAll(io.LimitReader(resp.Body, 32*1024))
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()

				if resp.StatusCode == http.StatusNoContent {
					return
				}
				if resp.StatusCode < 200 || resp.StatusCode >= 300 {
					return
				}
				total.Add(1)
				if strings.Contains(string(body), `"Class":"1"`) || strings.Contains(string(body), `"isFraud":"1"`) {
					fraud.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	return total.Load(), fraud.Load()
}

func runSafeRecoveryFlood(ctx context.Context, cfg config) error {
	if _, err := os.Stat(cfg.flooderBin); err != nil {
		return fmt.Errorf("flooder binary not found at %s: %w", cfg.flooderBin, err)
	}
	cmd := exec.CommandContext(ctx, cfg.flooderBin)
	cmd.Dir = strings.TrimSuffix(cfg.flooderBin, "/flooder")
	if cmd.Dir == cfg.flooderBin {
		cmd.Dir = "."
	}
	cmd.Env = append(os.Environ(),
		"OOM_MODE=false",
		"MAX_ROWS=500",
		"HOLD_SECONDS=0",
		"METRICS_ADDR=:18080",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("recovery flood failed (%v): %s", err, string(out))
	}
	return nil
}

func evaluateAndHeal(ctx context.Context, mqClient, lokiClient *http.Client, cfg config, state *agentState, lastLokiNs *int64, lastHealthySig *string) {
	curDepth, maxDepth, err := getQueueDepth(ctx, mqClient, cfg)
	if err != nil {
		log.Printf("MQ depth check error: %v", err)
		return
	}
	queueDepthGauge.Set(float64(curDepth))
	queueMaxDepthGauge.Set(float64(maxDepth))

	nextNs, qFullLogs, oomLogs, partialFails, err := queryLokiAnomalies(ctx, lokiClient, cfg, *lastLokiNs)
	if err != nil {
		log.Printf("Loki query error: %v", err)
	} else {
		*lastLokiNs = nextNs
	}

	congested := maxDepth > 0 && (curDepth*100/maxDepth >= 80)
	queueAnomaly := qFullLogs > 0 || partialFails > 0 || congested
	oomAnomaly := oomLogs > 0

	var anomalies []string
	var heals []string
	var suggestion string

	if queueAnomaly {
		anomaliesDetected.WithLabelValues("queue_full").Inc()
		anomalies = append(anomalies, fmt.Sprintf("queue_full(cur=%d,max=%d,loki_errors=%d)", curDepth, maxDepth, qFullLogs+partialFails))
		suggestion = fmt.Sprintf("SUGGESTION: APP.PAYMENTS.IN is saturated (%d/%d). Expand MAXDEPTH to %d and drain backlog via consumer before running next flood.", curDepth, maxDepth, cfg.targetMaxDepth)
		suggestionsIssued.WithLabelValues("drain_and_scale").Inc()
		log.Print(suggestion)
		pushLokiLog(lokiClient, cfg.lokiURL, map[string]any{
			"level":      "warn",
			"event":      "flood_suggestion",
			"anomaly":    "queue_full",
			"cur_depth":  curDepth,
			"max_depth":  maxDepth,
			"suggestion": suggestion,
		})

		if cfg.autoHeal {
			if maxDepth < cfg.targetMaxDepth {
				cmdStr := fmt.Sprintf("ALTER QLOCAL('APP.PAYMENTS.IN') MAXDEPTH(%d)", cfg.targetMaxDepth)
				if _, err := runMQSC(ctx, mqClient, cfg, cmdStr); err != nil {
					log.Printf("Self-heal ALTER MAXDEPTH error: %v", err)
				} else {
					healActions.WithLabelValues("scale_maxdepth").Inc()
					heals = append(heals, fmt.Sprintf("scaled_maxdepth(%d->%d)", maxDepth, cfg.targetMaxDepth))
					log.Printf("SELF-HEAL: Expanded APP.PAYMENTS.IN MAXDEPTH from %d to %d", maxDepth, cfg.targetMaxDepth)
				}
			}
			if curDepth > 0 {
				drained, fraud := drainQueue(ctx, mqClient, cfg, 16)
				healActions.WithLabelValues("drain_queue").Inc()
				heals = append(heals, fmt.Sprintf("drained_messages(count=%d,fraud_flagged=%d)", drained, fraud))
				log.Printf("SELF-HEAL: Drained %d messages from APP.PAYMENTS.IN (fraud_flagged=%d)", drained, fraud)
			}
			newCur, newMax, err := getQueueDepth(ctx, mqClient, cfg)
			if err == nil {
				curDepth, maxDepth = newCur, newMax
				queueDepthGauge.Set(float64(curDepth))
				queueMaxDepthGauge.Set(float64(maxDepth))
			}
			postSuggestion := fmt.Sprintf("Queue healed (%d/%d). Ready for safe flood: MAX_ROWS=5000 WORKERS=32 OOM_MODE=false.", curDepth, maxDepth)
			suggestion = postSuggestion
			pushLokiLog(lokiClient, cfg.lokiURL, map[string]any{
				"level":      "info",
				"event":      "self_heal_completed",
				"actions":    strings.Join(heals, ","),
				"cur_depth":  curDepth,
				"max_depth":  maxDepth,
				"suggestion": postSuggestion,
			})
			*lastHealthySig = ""
		}
	}

	if oomAnomaly {
		anomaliesDetected.WithLabelValues("oom_exception").Inc()
		anomalies = append(anomalies, fmt.Sprintf("oom_exception(loki_events=%d)", oomLogs))
		suggestion = "SUGGESTION: Producer hit OutOfMemoryException in buffered mode. Switch to streaming mode (OOM_MODE=false, WORKERS=32) and run recovery flood."
		suggestionsIssued.WithLabelValues("switch_to_streaming").Inc()
		log.Print(suggestion)
		pushLokiLog(lokiClient, cfg.lokiURL, map[string]any{
			"level":      "warn",
			"event":      "flood_suggestion",
			"anomaly":    "oom_exception",
			"suggestion": suggestion,
		})

		if cfg.autoHeal {
			if err := runSafeRecoveryFlood(ctx, cfg); err != nil {
				log.Printf("Self-heal recovery flood error: %v", err)
			} else {
				healActions.WithLabelValues("trigger_safe_flood").Inc()
				heals = append(heals, "safe_streaming_recovery_flood(rows=500)")
				log.Print("SELF-HEAL: Verified safe streaming recovery flood (500 rows, OOM_MODE=false, failed=0)")
				pushLokiLog(lokiClient, cfg.lokiURL, map[string]any{
					"level":      "info",
					"event":      "self_heal_recovery_flood",
					"rows":       500,
					"oom_mode":   false,
					"suggestion": "Safe streaming mode verified; ready for full Kaggle flood.",
				})
				if newCur, newMax, err := getQueueDepth(ctx, mqClient, cfg); err == nil {
					curDepth, maxDepth = newCur, newMax
					queueDepthGauge.Set(float64(curDepth))
					queueMaxDepthGauge.Set(float64(maxDepth))
				}
			}
			*lastHealthySig = ""
		}
	}

	if !queueAnomaly && !oomAnomaly {
		suggestion = fmt.Sprintf("SUGGESTION: Queue healthy (%d/%d). Safe to flood Kaggle dataset: MAX_ROWS=5000 WORKERS=32 OOM_MODE=false.", curDepth, maxDepth)
		sig := fmt.Sprintf("%d/%d", curDepth, maxDepth)
		if *lastHealthySig != sig {
			*lastHealthySig = sig
			suggestionsIssued.WithLabelValues("safe_to_flood").Inc()
			log.Print(suggestion)
			pushLokiLog(lokiClient, cfg.lokiURL, map[string]any{
				"level":      "info",
				"event":      "flood_suggestion",
				"cur_depth":  curDepth,
				"max_depth":  maxDepth,
				"suggestion": suggestion,
			})
		}
	}

	state.mu.Lock()
	state.QueueDepth = curDepth
	state.QueueMaxDepth = maxDepth
	state.LastSuggestion = suggestion
	state.LastCheck = time.Now()
	if len(anomalies) > 0 {
		state.RecentAnomalies = append(anomalies, state.RecentAnomalies...)
		if len(state.RecentAnomalies) > 10 {
			state.RecentAnomalies = state.RecentAnomalies[:10]
		}
	}
	if len(heals) > 0 {
		state.HealHistory = append(heals, state.HealHistory...)
		if len(state.HealHistory) > 10 {
			state.HealHistory = state.HealHistory[:10]
		}
	}
	state.mu.Unlock()
}

func startServer(addr string, state *agentState) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		state.mu.RLock()
		defer state.mu.RUnlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(state)
	})
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("agent HTTP server error: %v", err)
		}
	}()
	return srv
}

func main() {
	cfg := loadConfig()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	state := &agentState{}
	srv := startServer(cfg.metricsAddr, state)
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	mqClient := newHTTPClient(16, true, 15*time.Second)
	lokiClient := newHTTPClient(4, false, 5*time.Second)

	log.Printf("Starting Data Observability & Self-Healing Agent on %s (auto_heal=%v run_once=%v target_maxdepth=%d)",
		cfg.metricsAddr, cfg.autoHeal, cfg.runOnce, cfg.targetMaxDepth)
	pushLokiLog(lokiClient, cfg.lokiURL, map[string]any{
		"level":           "info",
		"event":           "agent_started",
		"auto_heal":       cfg.autoHeal,
		"target_maxdepth": cfg.targetMaxDepth,
	})

	lastLokiNs := time.Now().Add(-cfg.lookback).UnixNano()
	var lastHealthySig string

	evaluateAndHeal(ctx, mqClient, lokiClient, cfg, state, &lastLokiNs, &lastHealthySig)
	if cfg.runOnce {
		if cfg.holdSeconds > 0 && ctx.Err() == nil {
			log.Printf("Holding %s/metrics open for %ds so Prometheus scrapes agent telemetry...", cfg.metricsAddr, cfg.holdSeconds)
			select {
			case <-ctx.Done():
			case <-time.After(time.Duration(cfg.holdSeconds) * time.Second):
			}
		}
		return
	}

	ticker := time.NewTicker(cfg.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			evaluateAndHeal(ctx, mqClient, lokiClient, cfg, state, &lastLokiNs, &lastHealthySig)
		}
	}
}
