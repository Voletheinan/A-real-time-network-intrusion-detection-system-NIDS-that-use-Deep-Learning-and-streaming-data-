# 🛡️ NIDS Real-Time System

A **Real-Time Network Intrusion Detection System** using Deep Learning (CNN-LSTM) to analyze network traffic streamed through Apache Kafka, classify traffic as normal or attack, and display monitoring results on a web dashboard.

## 📋 Table of Contents

- [Features](#features)
- [Architecture](#architecture)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Usage](#usage)
- [API Reference](#api-reference)
- [Model Details](#model-details)
- [Contributing](#contributing)
- [License](#license)

## ✨ Features

- **Real-time Processing**: Stream network traffic through Apache Kafka
- **Deep Learning Model**: CNN-LSTM architecture for accurate intrusion detection
- **Multi-class Classification**: Detect various attack types (DDoS, PortScan, BruteForce, etc.)
- **Web Dashboard**: Real-time monitoring with charts and alert notifications
- **Scalable Architecture**: Distributed processing with Kafka
- **Alert System**: Multi-level alerts (Critical, High, Medium, Low)
- **Persistence**: MongoDB storage for historical alert analysis

## 🏗️ Architecture

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   Data Source   │────▶│  Kafka Broker   │────▶│  ML Consumer    │
│  (Network/Sim)  │     │                 │     │  (Prediction)   │
└─────────────────┘     └─────────────────┘     └────────┬────────┘
                                                         │
                        ┌─────────────────┐              │
                        │   Dashboard     │◀─────────────┘
                        │   (Node.js)     │
                        └─────────────────┘
```

## 📁 Project Structure

```
NIDS-RealTime-System/
│
├── preprocessing/             # Data preprocessing modules
│   ├── clean_data.py          # Data cleaning
│   ├── encode_features.py     # Feature encoding
│   ├── normalize.py           # Data normalization
│   └── imbalance_handling.py  # Handle class imbalance
│
├── model/                     # ML Model modules
│   ├── config.py              # Model configuration
│   ├── train_model.py         # Training script
│   ├── evaluate_model.py      # Evaluation metrics
│   ├── predict.py             # Prediction module
│   └── saved_model/           # Saved model files
│
├── streaming/                 # Kafka streaming
│   ├── config.py              # Kafka configuration
│   ├── main.py                # Pipeline orchestrator
│   ├── producer/              # Kafka producer
│   ├── consumer/              # Kafka consumer with ML
│   └── simulator/             # Traffic simulator
│
├── dashboard/                 # Web dashboard (Node.js)
│   ├── app.js                 # Express application
│   ├── config/                # Configuration files
│   ├── controllers/           # Route controllers
│   ├── models/                # Database models
│   ├── routes/                # API routes
│   ├── services/              # Business logic
│   ├── views/                 # EJS templates
│   └── public/                # Static assets
│
├── docker/                    # Docker configurations
│   └── kafka-docker-compose.yml
│
├── tests/                     # Unit tests
│
├── logs/                      # Log files (runtime)
│
├── .env.example               # Environment template
├── .gitignore
├── requirements.txt           # Python dependencies
└── README.md

../Data/                       # LuFlow dataset (parent dir)
├── 2020/, 2021/, 2022/        # Raw network flow data
├── models/                    # Trained models
└── *.ipynb                    # Notebooks for preprocessing/training

../processed_data/             # Processed data (parent dir)
├── train_processed.csv        # Training data
├── test_processed.csv         # Test data
├── standard_scaler.joblib     # Feature scaler
└── label_encoder.joblib       # Label encoder
```

## 📦 Prerequisites

- **Python** >= 3.10
- **Node.js** >= 18.0
- **Docker** and **Docker Compose**
- **MongoDB** (or use Docker)
- **Apache Kafka** (provided via Docker)

## 🚀 Installation

### 1. Clone Repository

```bash
git clone https://github.com/yourusername/NIDS-RealTime-System.git
cd NIDS-RealTime-System
```

### 2. Setup Python Environment

```bash
# Create virtual environment
python -m venv venv

# Activate (Windows)
.\venv\Scripts\activate

# Activate (Linux/Mac)
source venv/bin/activate

# Install dependencies
pip install -r requirements.txt
```

### 3. Setup Node.js Dashboard

```bash
cd dashboard
npm install
cd ..
```

### 4. Start Kafka Services

```bash
cd docker
docker-compose -f kafka-docker-compose.yml up -d
cd ..
```

### 5. Configure Environment

```bash
# Copy environment template
cp .env.example .env

# Edit .env with your settings
```

## 🎯 Usage

### 1. Train the Model

```bash
# Using preprocessed data from parent directory
python -m model.train_model ../processed_data/train_processed.csv ../processed_data/test_processed.csv
```

### 2. Start Stream Simulator (Optional)

```bash
# Simulate network traffic (test mode)
python -m streaming.simulator.stream_generator --mode test --count 10

# Generate samples to file
python -m streaming.simulator.stream_generator --mode sample --output samples.json
```

### 3. Run Full Streaming Pipeline

```bash
# Run with synthetic data
python -m streaming.main --mode both --rate 10 --duration 60

# Run with real data and model
python -m streaming.main --mode both \
    --data ../processed_data/test_processed.csv \
    --model ../Data/models/cnn_lstm_luflow.keras \
    --scaler ../processed_data/standard_scaler.joblib
```

### 4. Start Dashboard

```bash
cd dashboard
npm start

# Access at http://localhost:3000
```

## 📡 API Reference

### Alerts API

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/api/alerts` | Get all alerts (paginated) |
| GET | `/api/alerts/:id` | Get alert by ID |
| GET | `/api/alerts/stats` | Get alert statistics |
| POST | `/api/alerts` | Create new alert |
| PUT | `/api/alerts/:id` | Update alert |
| DELETE | `/api/alerts/:id` | Delete alert |

### WebSocket Events

| Event | Direction | Description |
|-------|-----------|-------------|
| `traffic` | Server → Client | Real-time traffic data |
| `alert` | Server → Client | New alert notification |
| `stats` | Server → Client | Updated statistics |

## 🧠 Model Details

### Architecture: CNN-LSTM

```
Input (1, N features)
    │
    ▼
Conv1D (64 filters) → BatchNorm → ReLU
    │
    ▼
Conv1D (128 filters) → BatchNorm → ReLU
    │
    ▼
Bidirectional LSTM (128 units)
    │
    ▼
Bidirectional LSTM (64 units)
    │
    ▼
Dense (256) → BatchNorm → Dropout (0.5)
    │
    ▼
Dense (128) → BatchNorm → Dropout (0.5)
    │
    ▼
Output (Softmax - N classes)
```

### Attack Types Detected

- ✅ Normal Traffic
- ⚠️ DDoS Attack
- ⚠️ Port Scanning
- ⚠️ Brute Force
- ⚠️ Infiltration
- ⚠️ Botnet
- ⚠️ Web Attack

## 🔧 Configuration

### Kafka Topics

| Topic | Description |
|-------|-------------|
| `network-traffic-raw` | Raw network traffic data |
| `network-traffic-predictions` | Prediction results |
| `network-alerts` | Alert notifications |

### Environment Variables

See [.env.example](.env.example) for all configuration options.

## 🚀 Event-Driven Streaming-First (V2)

This repository now includes a production-style event-driven architecture with continuous learning:

```text
Data Source -> Kafka -> Flink -> Inference API -> Decision Engine
-> MongoDB + Elasticsearch + Data Lake -> Feature Store
-> Spark Retrain -> MLflow Registry -> Auto Deploy
```

### New Modules

- `configs/` central YAML and env override config
- `ingestion/` Kafka producer with partition key and synthetic network events
- `streaming/flink_job.py` Flink parsing, windowing, aggregation, and model scoring workflow
- `serving/api.py` FastAPI inference service for active model
- `storage/` Decision Engine with MongoDB, Elasticsearch, Data Lake, Feature Store
- `pipeline/retrain_pipeline.py` Spark retraining pipeline
- `orchestration/continuous_learning.py` feedback loop for auto retrain and auto deploy
- `ml/` model/training/inference submodules with MLflow tracking and model promotion

### V2 Local Run (Quick Path)

```bash
# 1) Start infra stack
cd docker
docker compose -f kafka-docker-compose.yml up -d

# 2) Start inference API
python -m serving.api --config configs/system_config.yaml

# 3) Start Flink stream job
python -m streaming.flink_job --config configs/system_config.yaml

# 4) Start traffic ingestion
python -m ingestion.kafka_producer --config configs/system_config.yaml --rate 20 --count 5000

# 5) Start continuous learning loop
python -m orchestration.continuous_learning --config configs/system_config.yaml
```

Detailed architecture and runbook: [docs/event-driven-streaming-architecture.md](docs/event-driven-streaming-architecture.md)

## 🧪 Testing

```bash
# Run Python tests
pytest tests/

# Run with coverage
pytest --cov=. tests/
```

## 📊 Dashboard Screenshots

The dashboard provides:
- Real-time traffic monitoring
- Attack classification pie chart
- Alert level statistics
- Recent alerts table
- Toast notifications for critical alerts

## 🤝 Contributing

1. Fork the repository
2. Create feature branch (`git checkout -b feature/AmazingFeature`)
3. Commit changes (`git commit -m 'Add AmazingFeature'`)
4. Push to branch (`git push origin feature/AmazingFeature`)
5. Open Pull Request

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 👥 Authors

- Your Name - Initial work

## 🙏 Acknowledgments

- LuFlow Dataset
- Apache Kafka
- TensorFlow/Keras
- Socket.IO
