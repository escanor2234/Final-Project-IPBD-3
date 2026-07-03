# Distributed End-to-End Run Guide via Tailscale

This guide runs the project as a simple two-machine distributed demo:

- **Producer machine / WSL Ubuntu:** `100.87.179.101`
- **Consumer machine / Windows + Docker:** `100.80.138.64`

The role split is:

```text
Producer WSL Ubuntu
→ sends market and news events to Kafka over Tailscale

Consumer Windows Docker host
→ runs Kafka, Cassandra, API, dashboard, MLflow, Grafana, HDFS, and online inference
→ consumes events, writes data/predictions, and serves the dashboard
```

Important rule:

```text
Do not run online_market_inference.py on the producer WSL machine.
```

Online inference is a **consumer** because it reads from Kafka and writes predictions to Cassandra. It should run on the **Consumer Windows/Docker machine**.

---

## 0. IP Reference

Use these exact IPs throughout the guide:

```text
Producer WSL Ubuntu:      100.87.179.101
Consumer Windows/Docker:  100.80.138.64
```

Kafka for remote producers:

```text
100.80.138.64:29093
```

Dashboard from browser:

```text
http://100.80.138.64:5173
```

---

## 1. Tailscale Connectivity Check

### On Consumer Windows PowerShell

```powershell
tailscale ip -4
```

Expected:

```text
100.80.138.64
```

### On Producer WSL Ubuntu

```bash
tailscale ip -4
```

Expected:

```text
100.87.179.101
```

### From Producer WSL, test Consumer reachability

```bash
ping 100.80.138.64
```

You should receive replies.

---

## 2. Consumer Windows: Open Required Firewall Ports

Run **Windows PowerShell as Administrator** on the Consumer machine:

```powershell
New-NetFirewallRule -DisplayName "Market Kafka Tailscale 29093" -Direction Inbound -Protocol TCP -LocalPort 29093 -Action Allow
New-NetFirewallRule -DisplayName "Market Kafka Local 9092" -Direction Inbound -Protocol TCP -LocalPort 9092 -Action Allow
New-NetFirewallRule -DisplayName "Market API 8000" -Direction Inbound -Protocol TCP -LocalPort 8000 -Action Allow
New-NetFirewallRule -DisplayName "Market Dashboard 5173" -Direction Inbound -Protocol TCP -LocalPort 5173 -Action Allow
New-NetFirewallRule -DisplayName "Market Grafana 3000" -Direction Inbound -Protocol TCP -LocalPort 3000 -Action Allow
New-NetFirewallRule -DisplayName "Market MLflow 5000" -Direction Inbound -Protocol TCP -LocalPort 5000 -Action Allow
New-NetFirewallRule -DisplayName "Market Prometheus 9090" -Direction Inbound -Protocol TCP -LocalPort 9090 -Action Allow
New-NetFirewallRule -DisplayName "Market HDFS NameNode 9870" -Direction Inbound -Protocol TCP -LocalPort 9870 -Action Allow
```

Only Kafka port `29093` is required for the Producer machine. The other ports are useful if another laptop needs to view the dashboard or monitoring pages.

---

## 3. Consumer Windows: Configure Kafka for Tailscale

On the **Consumer Windows machine**, open:

```text
infra/docker/compose.local.yml
```

In the `kafka` service, make sure it exposes both normal host access and Tailscale access:

```yaml
kafka:
  image: apache/kafka:4.1.2
  container_name: market_kafka
  ports:
    - "9092:9092"
    - "29093:29093"
  environment:
    KAFKA_NODE_ID: 1
    KAFKA_PROCESS_ROLES: broker,controller

    # localhost:9092 = local host tools on Consumer laptop
    # kafka:29092 = Docker-to-Docker internal access
    # 100.80.138.64:29093 = remote Producer over Tailscale
    KAFKA_LISTENERS: PLAINTEXT://:9092,INTERNAL://:29092,TAILSCALE://:29093,CONTROLLER://:9093
    KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092,INTERNAL://kafka:29092,TAILSCALE://100.80.138.64:29093
    KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,INTERNAL:PLAINTEXT,TAILSCALE:PLAINTEXT,CONTROLLER:PLAINTEXT

    KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
    KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
    KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
    KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
    KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
    KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
    KAFKA_NUM_PARTITIONS: 3
  restart: unless-stopped
```

The critical part is:

```yaml
TAILSCALE://100.80.138.64:29093
```

If Kafka advertises `localhost`, the Producer machine will incorrectly try to connect to itself.

---

## 4. Consumer Windows: Start Backend Infrastructure

Run in **Consumer Windows PowerShell** from the project root:

```powershell
cd path\to\market-intel-bigdata
git checkout dev
git pull origin dev
```

Start infrastructure:

```powershell
docker compose -f infra/docker/compose.local.yml up -d --build kafka cassandra api dashboard prometheus grafana mlflow hadoop-namenode hadoop-datanode
```

Check containers:

```powershell
docker ps
```

Expected containers include:

```text
market_kafka
market_cassandra
market_api
market_dashboard
market_prometheus
market_grafana
market_mlflow
market_hadoop_namenode
market_hadoop_datanode
```

---

## 5. Consumer Windows: Initialize Kafka Topics, Cassandra Schema, and HDFS

Run in **Consumer Windows PowerShell**:

```powershell
# Kafka topics
docker exec -it market_kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic raw_market_ticks --partitions 3 --replication-factor 1
docker exec -it market_kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic raw_news_events --partitions 3 --replication-factor 1

# Cassandra schema
docker cp infra/cassandra/schema.cql market_cassandra:/schema.cql
docker exec -it market_cassandra cqlsh -f /schema.cql

# HDFS folders
docker exec -it market_hadoop_namenode hdfs dfs -mkdir -p /market-intel/raw/market
docker exec -it market_hadoop_namenode hdfs dfs -mkdir -p /market-intel/raw/news
docker exec -it market_hadoop_namenode hdfs dfs -mkdir -p /market-intel/features
docker exec -it market_hadoop_namenode hdfs dfs -mkdir -p /market-intel/model-artifacts
docker exec -it market_hadoop_namenode hdfs dfs -chmod -R 777 /market-intel
```

If Cassandra is not ready, wait 30-60 seconds and rerun the Cassandra schema command.

---

## 6. Consumer Windows: Prepare Model Artifacts and Daily Context

The Consumer machine needs model artifacts because online inference runs there.

If you already generated these files before, check them:

```powershell
dir data\features\daily_stock_context_latest.json
dir data\features\daily_stock_trend.json
dir data\model_artifacts\baseline_models\model_metrics.json
dir data\model_artifacts\online_serving\logistic_regression_online.json
```

If they are missing, generate them on the Consumer machine. The easiest path is to use WSL or a local Python/Spark environment on the Consumer laptop:

```bash
source .venv/bin/activate
make daily-backfill
make build-daily-features
make build-features
make train-cls
make train-reg
make export-online-model
```

Then restart API and dashboard so the generated files are visible:

```powershell
docker compose -f infra/docker/compose.local.yml up -d --build api dashboard
```

---

## 7. Consumer Windows: Start Online Inference

Online inference must run on the Consumer machine because it writes predictions to Cassandra.

Run in **Consumer Windows PowerShell**:

```powershell
docker compose -f infra/docker/compose.local.yml up -d --build online-inference
```

Watch logs:

```powershell
docker logs market_online_inference --tail 100 -f
```

Expected logs:

```text
Online market inference started
Kafka market topic: raw_market_ticks
Kafka news topic: raw_news_events
Symbols: ['AAPL', 'MSFT', 'NVDA', 'AMZN', 'TSLA']
Model: logistic_regression
Threshold: 0.47
Loaded daily context for symbols: ['AAPL', 'AMZN', 'MSFT', 'NVDA', 'TSLA']
```

Leave this log open during the demo.

---

## 8. Consumer Windows: Start Spark Consumers

These consumers move raw Kafka events into Cassandra tables used by the dashboard.

If Spark is installed on Consumer Windows/WSL, run these in two separate terminals.

### Terminal 1: Market Kafka to Cassandra

```bash
cd ~/dev/market-intel-bigdata
source .venv/bin/activate

export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export CASSANDRA_HOSTS=localhost
export CASSANDRA_KEYSPACE=market_intel

spark-submit spark/jobs/stream_market_ticks_cassandra.py
```

### Terminal 2: News Kafka to Cassandra

```bash
cd ~/dev/market-intel-bigdata
source .venv/bin/activate

export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export CASSANDRA_HOSTS=localhost
export CASSANDRA_KEYSPACE=market_intel

spark-submit spark/jobs/stream_news_events_cassandra.py
```

If you do not run these Spark consumers, online predictions may still be generated, but the dashboard market/news tables may not fully update from Cassandra.

---

## 9. Producer WSL: Configure Environment

On the **Producer WSL machine** (`100.87.179.101`):

```bash
cd ~/dev/market-intel-bigdata
git checkout dev
git pull origin dev
source .venv/bin/activate
```

Create or edit `.env`:

```bash
nano .env
```

Use this producer-only config:

```env
# Producer WSL sends events to Consumer Kafka over Tailscale
KAFKA_BOOTSTRAP_SERVERS=100.80.138.64:29093
KAFKA_MARKET_TOPIC=raw_market_ticks
KAFKA_NEWS_TOPIC=raw_news_events

HYBRID_SYMBOLS=AAPL,MSFT,NVDA,AMZN,TSLA
LIVE_SYMBOLS=AAPL,MSFT,NVDA,AMZN,TSLA,BTC-USD
HYBRID_LIVE_PROVIDER=yfinance
HYBRID_LIVE_MAX_MESSAGES=0
```

Do **not** put Cassandra settings in the Producer `.env` unless you intentionally want the Producer to connect to Cassandra.

Avoid this on the Producer:

```env
CASSANDRA_HOSTS=100.80.138.64
```

---

## 10. Producer WSL: Test Kafka Connectivity

From **Producer WSL**:

```bash
nc -vz 100.80.138.64 29093
```

Expected:

```text
succeeded
```

If `nc` is not installed:

```bash
sudo apt update
sudo apt install -y netcat-openbsd
```

Alternative Python test:

```bash
python - <<'PY'
import socket
s = socket.create_connection(("100.80.138.64", 29093), timeout=5)
print("Kafka Tailscale port reachable")
s.close()
PY
```

---

## 11. Producer WSL: Send Company News Events

Run on **Producer WSL**:

```bash
python services/producers/yahoo_rss_news_producer.py \
  --symbols AAPL,MSFT,NVDA,AMZN,TSLA \
  --max-events-per-symbol 5 \
  --bootstrap-servers 100.80.138.64:29093
```

On the **Consumer online-inference logs**, you should see:

```text
NEWS AAPL count=...
NEWS MSFT count=...
NEWS NVDA count=...
```

---

## 12. Producer WSL: Send Live Market Events Continuously

Run on **Producer WSL**:

```bash
python services/producers/hybrid_market_producer.py \
  --skip-historical \
  --live-provider yfinance \
  --live-max-messages 0
```

`--live-max-messages 0` means unlimited live streaming.

Stop with:

```text
Ctrl+C
```

For a short demo, use:

```bash
python services/producers/hybrid_market_producer.py \
  --skip-historical \
  --live-provider yfinance \
  --live-max-messages 100
```

---

## 13. Consumer Windows: Verify Data and Predictions

### Check online inference logs

```powershell
docker logs market_online_inference --tail 100 -f
```

Expected:

```text
prediction=UP/DOWN prob_up=... source=online_kafka_tick_inference
```

### Check Cassandra market rows

```powershell
docker exec -it market_cassandra cqlsh -e "SELECT symbol, event_time, source, market_price, volume FROM market_intel.market_ticks_by_symbol WHERE symbol = 'AAPL' LIMIT 5;"
```

### Check Cassandra news rows

```powershell
docker exec -it market_cassandra cqlsh -e "SELECT symbol, event_time, source, simple_sentiment_label, simple_sentiment_score, headline FROM market_intel.news_events_by_symbol WHERE symbol = 'AAPL' LIMIT 5;"
```

### Check Cassandra prediction rows

```powershell
docker exec -it market_cassandra cqlsh -e "SELECT symbol, event_time, model_name, market_price, predicted_direction, probability_up, probability_down, source FROM market_intel.model_predictions_by_symbol WHERE symbol = 'AAPL' LIMIT 10;"
```

Expected prediction source:

```text
online_kafka_tick_inference
```

---

## 14. Open Dashboard and Monitoring

Open from the Consumer laptop or any machine connected to the same Tailscale network.

### React Dashboard

```text
http://100.80.138.64:5173
```

### FastAPI Docs

```text
http://100.80.138.64:8000/docs
```

### Grafana

```text
http://100.80.138.64:3000
```

Login:

```text
username: admin
password: admin
```

### Prometheus

```text
http://100.80.138.64:9090
```

### MLflow

```text
http://100.80.138.64:5000
```

### HDFS NameNode

```text
http://100.80.138.64:9870
```

Dashboard checklist:

```text
WebSocket status = connected
Latest Price updates
Market Price Stream updates
Price + Online Prediction Timeline updates
Latest Model Predictions appears
Latest Company News appears
Daily Trend Context appears
Model Performance Comparison appears
System Performance Summary appears
```

---

## 15. Simple Daily Demo Commands

After the first-time setup, the demo is simple.

### Consumer Windows

PowerShell terminal 1:

```powershell
cd path\to\market-intel-bigdata

docker compose -f infra/docker/compose.local.yml up -d --build kafka cassandra api dashboard prometheus grafana mlflow online-inference
```

PowerShell terminal 2:

```powershell
docker logs market_online_inference --tail 100 -f
```

Spark consumer terminals, if available:

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export CASSANDRA_HOSTS=localhost
spark-submit spark/jobs/stream_market_ticks_cassandra.py
```

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export CASSANDRA_HOSTS=localhost
spark-submit spark/jobs/stream_news_events_cassandra.py
```

### Producer WSL

Terminal 1, news:

```bash
cd ~/dev/market-intel-bigdata
source .venv/bin/activate

python services/producers/yahoo_rss_news_producer.py \
  --symbols AAPL,MSFT,NVDA,AMZN,TSLA \
  --max-events-per-symbol 5 \
  --bootstrap-servers 100.80.138.64:29093
```

Terminal 2, live market:

```bash
cd ~/dev/market-intel-bigdata
source .venv/bin/activate

python services/producers/hybrid_market_producer.py \
  --skip-historical \
  --live-provider yfinance \
  --live-max-messages 0
```

Open dashboard:

```text
http://100.80.138.64:5173
```

---

## 16. Troubleshooting

### Producer cannot connect to Kafka

On Producer WSL:

```bash
nc -vz 100.80.138.64 29093
```

If it fails:

- check Tailscale is connected on both devices
- check Consumer Windows firewall allows `29093`
- check Kafka container is running
- check `KAFKA_ADVERTISED_LISTENERS` contains `TAILSCALE://100.80.138.64:29093`
- restart Kafka:

```powershell
docker compose -f infra/docker/compose.local.yml up -d --build kafka
```

### Online inference cannot connect to Kafka

Inside Docker, online inference must use:

```text
kafka:29092
```

Do not change online inference to `100.80.138.64:29093` if it runs inside Docker.

### Producer gets Cassandra timeout

That means you accidentally ran a consumer/inference script on the Producer machine.

Do not run this on Producer WSL:

```bash
python services/inference/online_market_inference.py
```

Run it on the Consumer machine through Docker:

```powershell
docker compose -f infra/docker/compose.local.yml up -d --build online-inference
```

### Dashboard opens but no market/news data

Make sure Spark consumers are running on the Consumer side:

```bash
spark-submit spark/jobs/stream_market_ticks_cassandra.py
spark-submit spark/jobs/stream_news_events_cassandra.py
```

Then send events again from Producer WSL.

### Dashboard WebSocket disconnected

Test API:

```powershell
curl.exe "http://100.80.138.64:8000/api/v1/health"
```

Restart API and dashboard:

```powershell
docker compose -f infra/docker/compose.local.yml up -d --build api dashboard
```

---

## 17. Presentation Explanation

```text
Pada demo terdistribusi ini, WSL Ubuntu pada machine producer berperan sebagai node ingestion yang mengambil data market live dan berita perusahaan, lalu mengirimkannya ke Kafka melalui jaringan Tailscale. Machine consumer berbasis Windows dan Docker menjalankan Kafka, Cassandra, online inference, FastAPI, dashboard, MLflow, HDFS, Prometheus, dan Grafana. Alur end-to-end berjalan ketika event dari producer diterima Kafka, diproses oleh consumer dan online inference, disimpan ke Cassandra, lalu divisualisasikan melalui dashboard real-time.
```
