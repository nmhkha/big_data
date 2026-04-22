# Real-time Sentiment Analysis Pipeline

Hệ thống phân tích cảm xúc (sentiment analysis) theo thời gian thực, xây dựng trên nền tảng Big Data. Dữ liệu giả lập từ mạng xã hội được đưa vào Apache Kafka, xử lý và phân loại bằng PySpark Structured Streaming + MLlib, lưu vào Elasticsearch và hiển thị trực tiếp trên Kibana dashboard.

---

## Kiến trúc hệ thống

```
┌─────────────┐     produce      ┌─────────────┐     consume      ┌──────────────────────┐
│   Simulator │ ───────────────► │    Kafka     │ ───────────────► │   PySpark Streaming  │
│  (50 msg/s) │                  │  raw-posts   │                  │  MLlib Naive Bayes   │
└─────────────┘                  └─────────────┘                  └──────────┬───────────┘
                                                                              │ write
                                                                              ▼
                                                                   ┌──────────────────────┐
                                                                   │    Elasticsearch     │
                                                                   │  sentiment-stream    │
                                                                   └──────────┬───────────┘
                                                                              │ query
                                                                              ▼
                                                                   ┌──────────────────────┐
                                                                   │       Kibana         │
                                                                   │  Real-time Dashboard │
                                                                   └──────────────────────┘
```

---

## Tech Stack

| Component | Image / Version | Vai trò |
|---|---|---|
| Python | 3.10 | Simulator, training script |
| Apache Kafka | `confluentinc/cp-kafka:7.5.0` (Kafka 3.5) | Message queue |
| Kafka UI | `provectuslabs/kafka-ui:latest` | Monitor Kafka |
| Apache Spark | `apache/spark:3.4.1-python3` | Stream processing + MLlib |
| PySpark | 3.4.1 | Structured Streaming, Naive Bayes |
| Elasticsearch | 8.9.2 | Time-series storage |
| Kibana | 8.9.2 | Real-time visualization |

---

## Cấu trúc thư mục

```
sentiment-pipeline/
├── docker-compose.yml
├── .env
├── simulator/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py          # Sinh dữ liệu giả lập tweet/reddit
├── spark/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── streaming_job.py     # PySpark Structured Streaming + MLlib
│   └── submit_job.sh        # Script submit Spark job
└── model/
    ├── train_model.py       # Train Naive Bayes model
    └── sentiment_model/     # Saved PipelineModel (sinh ra sau khi train)
```

---

## Yêu cầu hệ thống

- Docker Engine >= 24.x
- Docker Compose >= 2.x
- RAM tối thiểu: **8 GB** (khuyến nghị 12 GB)
- Disk trống tối thiểu: **10 GB**
- Python 3.10 (để train model trên host)
- PySpark 3.4.1 (cài trên host để train)

---

## Hướng dẫn cài đặt và chạy

### Bước 1 — Clone project và chuẩn bị môi trường

```bash
git clone <repo-url>
cd sentiment-pipeline

# Cài dependencies trên host để train model
pip install pyspark==3.4.1
```

### Bước 2 — Train Naive Bayes model

Model được train trước trên host rồi mount vào Spark container.

```bash

# Train model (khoảng 30-60 giây)
python3 model/train_model.py
```

Kết quả mong đợi:

```
Training accuracy: 35/36 = 97.22%
Model saved to /tmp/sentiment_model
```

```bash
# Copy model vào project
cp -r /tmp/sentiment_model ./model/sentiment_model

# Verify
ls model/sentiment_model/
# metadata  stages
```

### Bước 3 — Cấu hình biến môi trường

Kiểm tra file `.env`:

```env
KAFKA_BROKER=kafka:29092
KAFKA_TOPIC=raw-posts
ES_HOST=elasticsearch
ES_PORT=9200
ES_INDEX=sentiment-stream
MSGS_PER_SECOND=50
```

> **Lưu ý:** `KAFKA_BROKER` phải dùng port `29092` (internal Docker network), không phải `9092`.

### Bước 4 — Thiết lập kernel parameter (Linux)

Elasticsearch yêu cầu `vm.max_map_count >= 262144`:

```bash
# Thiết lập tạm thời
sudo sysctl -w vm.max_map_count=262144

# Thiết lập vĩnh viễn (không mất sau reboot)
echo "vm.max_map_count=262144" | sudo tee -a /etc/sysctl.conf
sudo sysctl -p
```

### Bước 5 — Khởi động infrastructure

Khởi động từng bước để tránh lỗi dependency:

#### 5.1 — Khởi động Kafka

```bash
docker compose up kafka kafka-ui -d

# Đợi Kafka healthy (khoảng 30 giây)
docker compose ps kafka
# Status phải là: healthy
```

Kiểm tra Kafka UI tại `http://localhost:8080`.

#### 5.2 — Tạo Kafka topic

```bash
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create --topic raw-posts \
  --partitions 3 --replication-factor 1

# Kết quả: Created topic raw-posts.
```

#### 5.3 — Build và khởi động Spark

```bash
# Build image (lần đầu khoảng 3-5 phút)
docker compose build spark-master spark-worker

docker compose up spark-master spark-worker -d

# Kiểm tra Spark Master UI tại http://localhost:8081
```

#### 5.4 — Khởi động Elasticsearch

```bash
docker compose up elasticsearch -d

# Đợi ES green (khoảng 20-30 giây)
watch -n3 'curl -s http://localhost:9200/_cluster/health | python3 -m json.tool | grep status'
# Ctrl+C khi thấy "status": "green"
```

#### 5.5 — Set index template (replica=0 cho single-node)

Phải thực hiện **trước khi** bật Kibana:

```bash
curl -X PUT "http://localhost:9200/_template/default_replicas" \
  -H 'Content-Type: application/json' \
  -d '{
    "index_patterns": ["*"],
    "order": 0,
    "settings": { "number_of_replicas": 0 }
  }'

# Kết quả: {"acknowledged":true}
```

#### 5.6 — Khởi động Kibana

```bash
docker compose up kibana -d

# Theo dõi log, đợi đến khi thấy "http server running at http://0.0.0.0:5601"
docker compose logs kibana -f
```

Kibana khởi động lần đầu mất khoảng **2-3 phút**. Truy cập tại `http://localhost:5601`.

### Bước 6 — Chạy toàn bộ pipeline

#### 6.1 — Bật Simulator (sinh dữ liệu)

```bash
docker compose up simulator -d

# Kiểm tra simulator đang chạy
docker compose logs simulator -f
```

Kết quả mong đợi:

```
Connecting to Kafka at kafka:29092 ...
Connected to Kafka!
Producing 50 messages/sec to topic 'raw-posts' ...
[12:00:00] Sent 0 messages    | Last: positive | I love this product...
[12:00:10] Sent 500 messages  | Last: negative | This is terrible worst...
```

#### 6.2 — Submit Spark Streaming Job

```bash
docker exec spark-master /opt/spark/work-dir/submit_job.sh
```

Lần đầu chạy sẽ download JAR dependencies (~1-2 phút). Kết quả mong đợi:

```
SparkSession created, loading model...
Model loaded from /opt/spark/model/sentiment_model
Streaming started! Reading from 'raw-posts' → writing to ES 'sentiment-stream'
Waiting for data... (Ctrl+C to stop)

Batch 0: writing 250 records to ES index 'sentiment-stream'
+---------------+-----+
|predicted_label|count|
+---------------+-----+
|positive       |112  |
|negative       |89   |
|neutral        |49   |
+---------------+-----+
```

#### 6.3 — Kiểm tra data trong Elasticsearch

```bash
# Đếm số documents
curl -s http://localhost:9200/sentiment-stream/_count | python3 -m json.tool

# Xem document mẫu
curl -s "http://localhost:9200/sentiment-stream/_search?size=1&pretty"
```


## Truy cập các services

| Service | URL | Mô tả |
|---|---|---|
| Kafka UI | http://localhost:8080 | Monitor topics, messages |
| Spark Master UI | http://localhost:8081 | Monitor Spark jobs, workers |
| Spark Worker UI | http://localhost:8082 | Monitor executor |
| Elasticsearch | http://localhost:9200 | REST API |
| Kibana | http://localhost:5601 | Dashboard real-time |

---

## Dừng hệ thống

```bash
# Dừng tất cả container, giữ lại data (volumes)
docker compose down

# Dừng và xóa toàn bộ data (volumes) — reset hoàn toàn
docker compose down -v
```

---

## Xử lý lỗi thường gặp

### Kafka: `manifest not found`
Bitnami image không còn public. Dùng `confluentinc/cp-kafka:7.5.0`.

### Spark: `bitnami/spark not found`
Dùng `apache/spark:3.4.1-python3`.

### Elasticsearch: `port 9200 already allocated`
```bash
docker ps -a --filter "publish=9200"
docker rm -f <container_id>
```

### Elasticsearch: cluster status `red`
Disk usage > 85%. Thêm vào environment:
```yaml
- cluster.routing.allocation.disk.threshold_enabled=false
```

### Kibana: `index_not_green_timeout`
Set template replica=0 trước khi bật Kibana (xem Bước 5.5).

### Simulator: `KafkaTimeoutError`
Kiểm tra `.env` — `KAFKA_BROKER` phải là `kafka:29092`, không phải `kafka:9092`.

### Spark: `No module named 'numpy'`
Thêm `numpy==1.24.4` vào `spark/requirements.txt` rồi rebuild.

### `vm.max_map_count` quá thấp
```bash
sudo sysctl -w vm.max_map_count=262144
```

---

## Môn học
BTL môn **Big Data** — Hệ thống xử lý luồng dữ liệu thời gian thực với Apache Kafka, PySpark Structured Streaming và Elasticsearch.
