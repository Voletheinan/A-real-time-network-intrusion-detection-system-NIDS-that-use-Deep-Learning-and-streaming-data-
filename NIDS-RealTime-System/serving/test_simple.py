import requests

try:
    resp = requests.get('http://localhost:8001/api/v1/health')
    print('Health:', resp.json())
except Exception as e:
    print('Error:', e)

try:
    resp = requests.post('http://localhost:8001/api/v1/broker/predict', json={'features': [512.5, 10.2, 30.0]})
    print('Predict:', resp.json())
except Exception as e:
    print('Error:', e)