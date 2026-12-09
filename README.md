# IBM MQ Load Test, Observability & Self-Healing Pipeline

End-to-end messaging benchmark, observability stack, autonomous self-healing agent, and Playwright verification suite built with **Go**, **IBM MQ**, **Prometheus**, **Loki**, and **Grafana**.

## Architecture

- **Producer (`cmd/flooder`)** — Streams financial transaction CSV records row-by-row through a 32-goroutine worker pool into IBM MQ (`QM1` → `APP.PAYMENTS.IN`) over REST, reaching ~`722 msg/s` while keeping heap memory flat (`~3.5 MB`). Includes toggleable `OOM_MODE` and queue-full overflow testing (`:8080/metrics`).
- **Consumer (`cmd/consumer`)** — 16-worker concurrent consumer draining `APP.PAYMENTS.IN`, inspecting transactions for fraud flags (`Class=1` / `isFraud=1`), and exporting metrics (`:8081/metrics`).
- **Data Observability & Self-Healing Agent (`cmd/agent`)** — Polls Loki logs and IBM MQ REST MQSC queue depth, emits flood recommendations, scales `MAXDEPTH`, drains saturated backlogs, and verifies safe streaming recovery (`:8000/status`, `:8000/metrics`).
- **Grafana Dashboard (`monitoring/grafana-dashboard.json`)** — Unified dashboard with circular capacity/throughput gauges, donut flow breakdown, bar meters, latency/memory time-series, and unified Loki logs (`{job=~"ibmmq-flooder|ibmmq-consumer|ibmmq-agent"}`).
- **Playwright Verifier (`cmd/verifier/verify.mjs`)** — Headless Chromium script that logs into both the IBM MQ Web Console and Grafana and captures proof screenshots (`mq_console_proof.png`, `grafana_proof.png`).
- **Presentation Deck (`docs/deck.html`)** — Standalone 6-slide interactive HTML overview.

## Quick Start

### 1. Start IBM MQ Broker
```bash
docker compose up -d
```

### 2. Prepare Dataset
Place the Kaggle Credit Card Fraud CSV (`mlg-ulb/creditcardfraud`) at `datasets/financial_transactions_payload.csv`, or generate a synthetic PaySim-schema dataset:
```bash
python3 datasets/generate_dataset.py
```

### 3. Build Go Services
```bash
(cd cmd/flooder && CGO_ENABLED=0 go build -o flooder .)
(cd cmd/consumer && CGO_ENABLED=0 go build -o consumer .)
(cd cmd/agent && CGO_ENABLED=0 go build -o agent .)
```

### 4. Run the Live Pipeline (3 Terminals)
```bash
# Terminal 1 — Observability & Self-Healing Agent (:8000)
cd cmd/agent && POLL_SECONDS=2 ./agent

# Terminal 2 — Continuous Consumer (:8081)
cd cmd/consumer && WORKERS=16 CONTINUOUS=true ./consumer

# Terminal 3 — Producer Flood (:8080)
cd cmd/flooder && MAX_ROWS=10000 ./flooder
```

### 5. Failure Modes
```bash
# Controlled OOM test
cd cmd/flooder && OOM_MODE=true OOM_LIMIT_MB=256 MAX_ROWS=2000 ./flooder
```

### 6. Automated UI Verification (Playwright)
```bash
cd cmd/verifier
npm install && npx playwright install chromium
GRAFANA_USER=admin GRAFANA_PASSWORD=admin node verify.mjs
```