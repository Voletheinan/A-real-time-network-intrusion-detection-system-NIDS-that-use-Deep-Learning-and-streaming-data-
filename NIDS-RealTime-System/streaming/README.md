# NIDS Streaming Pipeline

Real-time network traffic streaming with AI-based intrusion detection using Apache Kafka.

## Architecture

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   CSV Data      │     │  Kafka Broker   │     │  AI Consumer    │
│  (Producer)     │────▶│  (Topic)        │────▶│  (Prediction)   │
└─────────────────┘     └─────────────────┘     └─────────────────┘
        │                       │                       │
        │                       ▼                       ▼
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   Simulator     │     │  Dead Letter    │     │   Dashboard     │
│  (Synthetic)    │     │  Queue (DLQ)    │     │   (Real-time)   │
└─────────────────┘     └─────────────────┘     └─────────────────┘
```

## Key Features

- ✅ **Schema Validation** - Validates all incoming messages
- ✅ **Double-Scaling Prevention** - `_scaled` flag prevents scaling already-scaled data  
- ✅ **Dead Letter Queue** - Failed messages sent to DLQ for analysis
- ✅ **Manual Offset Commit** - Reliable message processing
- ✅ **Latency Monitoring** - Real-time latency tracking (min/max/avg)
- ✅ **Retry Mechanism** - Automatic reconnection with backoff
- ✅ **Batch Sending** - Improved producer throughput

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
--scaled      Force _scaled=True (data is pre-scaled)
--raw         Force _scaled=False (data is raw/unscaled)
--linger-ms   Time to wait before sending batch (default: 5ms)
--batch-size  Maximum batch size in bytes (default: 16KB)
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
--dashboard     Dashboard URL (default: http://localhost:3000)
--quiet         Suppress verbose output
--no-dlq        Disable Dead Letter Queue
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
  "_source": "csv",
  "_scaled": true
}
```

### Consumer Output
```
  🟢 [BENIGN    ] conf=0.95 latency=12.3ms | truth=benign ✓
  🔴 [MALICIOUS ] conf=0.87 latency=11.8ms | truth=malicious ✓
  🟡 [OUTLIER   ] conf=0.72 latency=13.1ms | truth=outlier ✓
  
  ======================================================================
    Consumer Statistics
  ======================================================================
    Duration:          60.1s
    Messages:          600
    Predictions:       600
    Throughput:        10.0 msg/s
  ----------------------------------------------------------------------
    📊 LATENCY METRICS
    Avg Latency:       12.40ms
    Min Latency:       8.20ms
    Max Latency:       45.30ms
  ----------------------------------------------------------------------
    🎯 PREDICTIONS
    🟢 Benign:         480
    🔴 Malicious:      90
    🟡 Outlier:        30
  ----------------------------------------------------------------------
    📈 ACCURACY
    Accuracy:          89.50%
    Correct:           537
    Wrong:             63
  ----------------------------------------------------------------------
    ⚠️ ERROR HANDLING
    Validation Errors: 2
    Processing Errors: 0
    Sent to DLQ:       2
    🚨 Alerts:         85
  ======================================================================
```

## Error Handling

### Schema Validation
Consumer validates all required fields:
```python
REQUIRED_FIELDS = [
    'avg_ipt', 'bytes_in', 'bytes_out', 'dest_ip', 'dest_port',
    'entropy', 'num_pkts_in', 'num_pkts_out', 'proto', 'src_ip',
    'src_port', 'time_end', 'time_start', 'total_entropy', 'duration'
]
```

### Dead Letter Queue
Failed messages are sent to `nids-dead-letter-queue` topic with:
- Original message
- Error description
- Error type (validation_error, processing_error, json_error)
- Timestamp

## Kafka Topics

| Topic | Description |
|-------|-------------|
| `network-traffic-raw` | Raw network traffic data |
| `network-traffic-predictions` | Prediction results |
| `network-alerts` | Intrusion alerts |
| `nids-dead-letter-queue` | Failed messages |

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
