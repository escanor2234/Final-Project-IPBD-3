# Set Hadoop Environment Variables for PySpark on Windows
$HadoopDir = "D:\Program Files\hadoop"
Write-Host "Setting HADOOP_HOME to: $HadoopDir" -ForegroundColor Cyan
$env:HADOOP_HOME = $HadoopDir
if (-not ($env:PATH -like "*$HadoopDir\bin*")) {
    $env:PATH = "$HadoopDir\bin;" + $env:PATH
    Write-Host "Added $HadoopDir\bin to PATH." -ForegroundColor Cyan
}

# Verify winutils.exe and hadoop.dll
$WinutilsPath = Join-Path $HadoopDir "bin\winutils.exe"
$HadoopDllPath = Join-Path $HadoopDir "bin\hadoop.dll"

if (-not (Test-Path $WinutilsPath)) {
    Write-Error "winutils.exe not found at $WinutilsPath! Please check your Hadoop installation."
    exit 1
}
if (-not (Test-Path $HadoopDllPath)) {
    Write-Error "hadoop.dll not found at $HadoopDllPath! Please check your Hadoop installation."
    exit 1
}
Write-Host "Verified winutils.exe and hadoop.dll in bin folder." -ForegroundColor Green

# Check if Docker is running
Write-Host "Checking if Docker is running..." -ForegroundColor Cyan
docker ps > $null
if ($LASTEXITCODE -ne 0) {
    Write-Error "Docker is not running! Please start Docker Desktop first."
    exit 1
}

# Step 1: Spin up backend containers (except online-inference for now, so it has the champion model)
Write-Host "Step 1: Starting infrastructure services..." -ForegroundColor Yellow
docker compose -f infra/docker/compose.local.yml up -d --build kafka cassandra api dashboard prometheus grafana mlflow hadoop-namenode hadoop-datanode

# Step 2: Wait for Cassandra to initialize
Write-Host "Step 2: Waiting 45 seconds for Cassandra to be fully ready..." -ForegroundColor Yellow
Start-Sleep -Seconds 45

# Step 3: Bootstrap Kafka topics, Cassandra schema, and HDFS directories
Write-Host "Step 3: Creating Kafka topics..." -ForegroundColor Yellow
docker exec -it market_kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic raw_market_ticks --partitions 3 --replication-factor 1
docker exec -it market_kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic raw_news_events --partitions 3 --replication-factor 1

Write-Host "Applying Cassandra Schema..." -ForegroundColor Yellow
docker cp infra/cassandra/schema.cql market_cassandra:/schema.cql
docker exec -it market_cassandra cqlsh -f /schema.cql

Write-Host "Creating HDFS directories..." -ForegroundColor Yellow
docker exec -it market_hadoop_namenode hdfs dfs -mkdir -p /market-intel/raw/market
docker exec -it market_hadoop_namenode hdfs dfs -mkdir -p /market-intel/raw/news
docker exec -it market_hadoop_namenode hdfs dfs -mkdir -p /market-intel/features
docker exec -it market_hadoop_namenode hdfs dfs -mkdir -p /market-intel/model-artifacts
docker exec -it market_hadoop_namenode hdfs dfs -chmod -R 777 /market-intel

# Step 4: Run Data Backfill and Feature Building
Write-Host "Step 4: Activating virtual environment and running daily backfill..." -ForegroundColor Yellow
& .venv\Scripts\activate.ps1

Write-Host "Running daily backfill from yfinance..." -ForegroundColor Yellow
python services/producers/yfinance_daily_backfill_producer.py --symbols AAPL,MSFT,NVDA,AMZN,TSLA --start 2010-01-01

Write-Host "Building daily stock features via Spark..." -ForegroundColor Yellow
spark-submit spark/jobs/build_daily_stock_features.py

Write-Host "Building market and news features via Spark..." -ForegroundColor Yellow
spark-submit spark/jobs/build_market_news_features.py

# Step 5: Model Training & Model Champion Export
Write-Host "Step 5: Training ML models..." -ForegroundColor Yellow
spark-submit ml/training/train_spark_baseline_models.py
spark-submit ml/training/train_spark_regression_models.py

Write-Host "Evaluating models and electing champion..." -ForegroundColor Yellow
python ml/evaluation/select_champion_model.py

Write-Host "Exporting champion model for online serving..." -ForegroundColor Yellow
python ml/serving/export_logistic_regression_online.py

# Step 6: Start Online Inference and Streaming
Write-Host "Step 6: Starting online inference container..." -ForegroundColor Yellow
docker compose -f infra/docker/compose.local.yml up -d --build online-inference

Write-Host "Spawning Spark Market Tick Stream Writer in a new terminal..." -ForegroundColor Yellow
Start-Process powershell -ArgumentList "-NoExit", "-Command", "`$env:HADOOP_HOME='$HadoopDir'; `$env:PATH='$HadoopDir\bin;' + `$env:PATH; .venv\Scripts\activate; spark-submit spark/jobs/stream_market_ticks_cassandra.py"

Write-Host "Spawning Spark News Event Stream Writer in a new terminal..." -ForegroundColor Yellow
Start-Process powershell -ArgumentList "-NoExit", "-Command", "`$env:HADOOP_HOME='$HadoopDir'; `$env:PATH='$HadoopDir\bin;' + `$env:PATH; .venv\Scripts\activate; spark-submit spark/jobs/stream_news_events_cassandra.py"

# Step 7: Start Live Producers
Write-Host "Step 7: Spawning RSS news producer in a new terminal..." -ForegroundColor Yellow
Start-Process powershell -ArgumentList "-NoExit", "-Command", ".venv\Scripts\activate; python services/producers/yahoo_rss_news_producer.py --symbols AAPL,MSFT,NVDA,AMZN,TSLA --max-events-per-symbol 5"

Write-Host "Spawning Live Stock Tick producer in a new terminal..." -ForegroundColor Yellow
Start-Process powershell -ArgumentList "-NoExit", "-Command", ".venv\Scripts\activate; python services/producers/hybrid_market_producer.py --skip-historical --live-provider yfinance --live-max-messages 0"

Write-Host "All pipeline services have been started! Open the dashboard at http://localhost:5173" -ForegroundColor Green
