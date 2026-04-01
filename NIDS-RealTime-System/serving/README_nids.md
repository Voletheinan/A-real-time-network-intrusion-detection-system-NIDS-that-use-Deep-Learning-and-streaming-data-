# NIDS API

This project is a FastAPI application designed to serve as a central 'intelligent broker' for a real-time network intrusion detection system (NIDS). It integrates various components of the NIDS pipeline, providing endpoints for predictions and health checks.

## Project Structure

```
nids_api
├── app
│   ├── api
│   │   └── v1
│   │       ├── endpoints
│   │       │   ├── broker.py
│   │       │   └── health.py
│   │       └── deps.py
│   ├── core
│   │   ├── config.py
│   │   └── security.py
│   ├── db
│   │   ├── base.py
│   │   └── session.py
│   ├── models
│   │   └── broker.py
│   ├── schemas
│   │   └── broker.py
│   ├── services
│   │   └── broker_service.py
│   ├── main.py
│   └── utils
│       └── logging.py
├── requirements.txt
├── README.md
└── .gitignore
```

## Setup Instructions

1. **Clone the repository:**
   ```
   git clone <repository-url>
   cd nids_api
   ```

2. **Create a virtual environment:**
   ```
   python -m venv venv
   source venv/bin/activate  # On Windows use `venv\Scripts\activate`
   ```

3. **Install dependencies:**
   ```
   pip install -r requirements.txt
   ```

4. **Run the application:**
   ```
   uvicorn app.main:app --reload
   ```

## Usage

- The API provides a `/predict` endpoint that accepts a POST request with a list of floats as input features. It returns a JSON response with the prediction and confidence score.
- The application is designed to be modular, allowing for easy expansion and feature addition.

## Future Enhancements

- Implement functionality to save alerts to MongoDB if the prediction is "Attack".
- Integrate real-time results sending to the Dashboard via WebSocket.

## License

This project is licensed under the MIT License. See the LICENSE file for details.