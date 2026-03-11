# NIDS Streaming Pipeline

Real-time network traffic streaming with AI-based intrusion detection using Apache Kafka.

## Architecture

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   CSV Data      │     │  Kafka Broker   │     │  AI Consumer    │
│  (Producer)     │────▶│  (Topic)        │────▶│  (Prediction)   │
└─────────────────┘     └─────────────────┘     └─────────────────┘
        │                                               │
        │                                               ▼
┌─────────────────┐                           ┌─────────────────┐
│   Simulator     │────────────────────────▶  │   Dashboard     │
│  (Synthetic)    │                           │   (Real-time)   │
└─────────────────┘                           └─────────────────┘
```

## Components

### 1. Producer (CSV → Kafka)
Streams network traffic data from CSV files to Kafka topic.

```bash
# Basic usage
python -m streaming.producer.csv_producer \
    --csv ../processed_data/test_processed.csv \
    --rate 10 \
    --duration 60

# Options
--csv         Path to CSV file
--broker      Kafka broker (default: localhost:9092)
--topic       Kafka topic (default: network-traffic-raw)
--rate        Messages per second (default: 10)
--duration    Duration in seconds (default: unlimited)
--shuffle     Shuffle data before streaming
--loop        Loop through data infinitely
```

### 2. Consumer (Kafka → AI Model)
Consumes traffic data from Kafka and performs real-time prediction.

```bash
# Basic usage
python -m streaming.consumer.ai_consumer \
    --model ../Data/models/cnn_lstm_luflow.keras \
    --scaler ../processed_data/standard_scaler.joblib

# Options
--broker        Kafka broker (default: localhost:9092)
--topic         Kafka topic (default: network-traffic-raw)
--group         Consumer group ID (default: nids-ai-consumer)
--model         Path to trained Keras model
--scaler        Path to StandardScaler
--max-messages  Maximum messages to process
--quiet         Suppress verbose output
```

### 3. Simulator (Synthetic Data)
Generates synthetic network traffic for testing.

```bash
# Test mode - print samples
python -m streaming.simulator.stream_generator --mode test --count 10

# Sample mode - save to file
python -m streaming.simulator.stream_generator --mode sample --output samples.json --count 1000

# Options
--mode            test | sample | stream
--count           Number of samples
--malicious-ratio Ratio of malicious traffic (default: 0.2)
--output          Output file for sample mode
```

## Quick Start

### Prerequisites
1. **Kafka** running on `localhost:9092`
2. **Python** packages: `kafka-python`, `tensorflow`, `pandas`, `numpy`

### Using Docker (Recommended)
```bash
# Start Kafka
cd ../docker
docker-compose -f kafka-docker-compose.yml up -d
```

### Run Pipeline

#### Option 1: Using run scripts
```bash
# Full pipeline (Producer + Consumer)
python run_pipeline.py --duration 120

# Separate terminals
# Terminal 1: Consumer
python run_consumer.py

# Terminal 2: Producer
python run_producer.py --duration 60
```

#### Option 2: Direct module execution
```bash
# Terminal 1: Start consumer
python -m streaming.consumer.ai_consumer \
    --model ../Data/models/cnn_lstm_luflow.keras \
    --scaler ../processed_data/standard_scaler.joblib

# Terminal 2: Start producer
python -m streaming.producer.csv_producer \
    --csv ../processed_data/test_processed.csv \
    --rate 20 \
    --duration 60
```

#### Option 3: Windows batch script
```cmd
start_pipeline.bat
```

## Data Flow

### Producer Output
```json
{
  "flow_id": "flow-1234567890-42",
  "timestamp": "2026-03-12T10:30:00",
  "avg_ipt": 0.0012,
  "bytes_in": 1500,
  "bytes_out": 500,
  "dest_ip": 192,
  "dest_port": 443,
  "entropy": 4.5,
  "num_pkts_in": 10,
  "num_pkts_out": 5,
  "proto": 6,
  "src_ip": 100,
  "src_port": 54321,
  "time_end": 1710234600.5,
  "time_start": 1710234600.0,
  "total_entropy": 9.0,
  "duration": 0.5,
  "_label": 0,
  "_label_name": "benign",
  "_source": "csv"
}
```

### Consumer Output
```
  🟢 [BENIGN    ] conf=0.95 | truth=benign ✓
  🔴 [MALICIOUS ] conf=0.87 | truth=malicious ✓
  🟡 [OUTLIER   ] conf=0.72 | truth=outlier ✓
  
  ======================================
    Consumer Statistics
  ======================================
    Duration:          60.1s
    Messages:          600
    Predictions:       600
    Throughput:        10.0 msg/s
  --------------------------------------
    🟢 Benign:         480
    🔴 Malicious:      90
    🟡 Outlier:        30
  --------------------------------------
    Accuracy:          89.50%
    Correct:           537
    Wrong:             63
    🚨 Alerts:         85
  ======================================
```

## Features

- ✅ **Real-time streaming** via Apache Kafka
- ✅ **AI prediction** using CNN-LSTM model
- ✅ **Accuracy tracking** against ground truth labels
- ✅ **Alert generation** for malicious traffic
- ✅ **Synthetic data** generation for testing
- ✅ **Configurable rate** limiting
- ✅ **Graceful shutdown** with statistics

## Kafka Topics

| Topic | Description |
|-------|-------------|
| `network-traffic-raw` | Raw network traffic data |
| `network-traffic-predictions` | Prediction results |
| `network-alerts` | Intrusion alerts |

## Configuration

Environment variables (`.env`):
```env
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_RAW_TOPIC=network-traffic-raw
KAFKA_PREDICTIONS_TOPIC=network-traffic-predictions
KAFKA_ALERTS_TOPIC=network-alerts
```

## Troubleshooting

### Kafka Connection Error
```
❌ Failed to connect to Kafka: NoBrokersAvailable
```
**Solution:** Ensure Kafka is running on the specified address.

### Model Load Error
```
❌ Failed to load model: No such file
```
**Solution:** Check the model path and ensure the `.keras` file exists.

### TensorFlow Warnings
Set environment variable to suppress warnings:
```bash
export TF_CPP_MIN_LOG_LEVEL=2
```

## File Structure

```
streaming/
├── __init__.py
├── config.py               # Kafka configuration
├── main.py                 # Original pipeline runner
├── run_pipeline.py         # Full pipeline script
├── run_producer.py         # Producer runner
├── run_consumer.py         # Consumer runner
├── run_simulator.py        # Simulator runner
├── start_pipeline.bat      # Windows batch script
│
├── producer/
│   ├── __init__.py
│   ├── kafka_producer.py   # Base Kafka producer
│   └── csv_producer.py     # CSV to Kafka producer
│
├── consumer/
│   ├── __init__.py
│   ├── kafka_consumer.py   # Base Kafka consumer
│   └── ai_consumer.py      # AI model consumer
│
└── simulator/
    ├── __init__.py
    └── stream_generator.py # Traffic generator
```
