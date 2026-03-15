# 🛡️ Real-Time Fraud Detection System

End-to-end streaming fraud detection pipeline using **Apache Kafka**, **Apache Spark**, **XGBoost**, and a live **Flask monitoring dashboard**.

![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.6-black?logo=apache-kafka)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-orange?logo=apache-spark)
![XGBoost](https://img.shields.io/badge/XGBoost-2.0-green)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker)

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     FRAUD DETECTION PIPELINE                    │
│                                                                 │
│  Transaction     Kafka          Spark              Dashboard    │
│  Simulator  ──►  Broker  ──►   Streaming  ──►     Flask +      │
│  (producer)      :9092         XGBoost            SSE + Redis  │
│                    │           scoring              :5000       │
│                    │                │                           │
│                    └── fraud-alerts ┘                           │
└─────────────────────────────────────────────────────────────────┘
```

### Components

| Component | Description |
|-----------|-------------|
| `kafka/producer.py` | Simulates high-volume transaction stream (configurable TPS + fraud injection rate) |
| `kafka/consumer.py` | Consumes transactions, scores with XGBoost, publishes fraud alerts back to Kafka |
| `spark/streaming_job.py` | PySpark Structured Streaming job — alternative to consumer for distributed scoring |
| `model/train.py` | Trains and evaluates the XGBoost classifier on synthetic transaction data |
| `model/predictor.py` | Lightweight inference wrapper (used by both Kafka consumer and Spark) |
| `data/generate_data.py` | Generates 51 K labelled synthetic transactions (50 K legit + 1 K fraud) |
| `dashboard/app.py` | Flask REST + SSE backend serving live metrics |
| `dashboard/templates/index.html` | Dark-mode monitoring dashboard with Chart.js visualisations |

---

## Quick Start

### Option A — Docker Compose (recommended)

```bash
# Clone
git clone https://github.com/vinaysheru7/fraud-detection-system.git
cd fraud-detection-system

# Build & start everything (Zookeeper, Kafka, Redis, producer, consumer, dashboard)
docker-compose up --build

# Open dashboard
open http://localhost:5000
```

### Option B — Local (virtualenv)

```bash
# Prerequisites: Java 11+, Kafka running on localhost:9092, Redis on localhost:6379

python -m venv venv && source venv/bin/activate
pip install -r requirements.txt

# 1. Generate training data
python data/generate_data.py

# 2. Train model (saves model/fraud_model.pkl)
python model/train.py

# 3. Start transaction producer (new terminal)
python kafka/producer.py

# 4. Start fraud consumer (new terminal)
python kafka/consumer.py

# 5. Start dashboard (new terminal)
python dashboard/app.py
```

---

## Model Details

**Algorithm:** XGBoost Gradient Boosted Trees  
**Training set:** 51,000 synthetic transactions (50K legit / 1K fraud — 2% rate)  
**Class imbalance:** Handled via `scale_pos_weight` (~50×)

### Feature Engineering

| Feature | Description |
|---------|-------------|
| `amount` | Transaction amount (USD) |
| `hour_of_day` | Hour 0–23 (fraud peaks late-night) |
| `day_of_week` | Day 0–6 |
| `merchant_category_encoded` | Label-encoded category |
| `transaction_velocity` | # transactions in last hour (high = risky) |
| `amount_zscore` | Deviation from user's historical mean |
| `distance_from_home` | Geographic distance from home address (km) |
| `is_foreign` | Cross-border flag |
| `is_online` | Card-not-present flag |
| `days_since_last_txn` | Recency (burst activity = risky) |

### Typical Metrics

| Metric | Value |
|--------|-------|
| ROC-AUC | ~0.98 |
| Average Precision | ~0.95 |
| Fraud Precision | ~0.92 |
| Fraud Recall | ~0.89 |

---

## Dashboard

Live monitoring at **http://localhost:5000**

- **KPI cards** — total transactions, fraud count, fraud rate %, avg risk score
- **Volume chart** — rolling 30-second legit vs fraud transaction stream
- **Risk histogram** — distribution of model confidence scores
- **Alerts table** — real-time fraud alerts with user, amount, risk score, and flags

Updates every 2 seconds via **Server-Sent Events (SSE)**.

---

## Configuration

All settings in `config/config.py` — override via environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |
| `FRAUD_THRESHOLD` | `0.5` | Score threshold for fraud flag |
| `TXN_RATE_PER_SECOND` | `10` | Simulated transaction rate |
| `FRAUD_INJECTION_RATE` | `0.02` | Fraction of injected fraud (2%) |
| `REDIS_HOST` | `localhost` | Redis for alert persistence |
| `DASHBOARD_PORT` | `5000` | Flask dashboard port |

---

## Project Structure

```
fraud-detection-system/
├── config/
│   └── config.py           # Central config
├── data/
│   └── generate_data.py    # Synthetic data generator
├── model/
│   ├── train.py            # XGBoost training + eval
│   └── predictor.py        # Inference wrapper
├── kafka/
│   ├── producer.py         # Transaction stream simulator
│   └── consumer.py         # Scoring + alert publisher
├── spark/
│   └── streaming_job.py    # PySpark Structured Streaming job
├── dashboard/
│   ├── app.py              # Flask backend (REST + SSE)
│   └── templates/
│       └── index.html      # Monitoring UI
├── utils/
│   └── helpers.py          # Shared utilities
├── docker-compose.yml
├── Dockerfile
└── requirements.txt
```

---

## License

MIT
