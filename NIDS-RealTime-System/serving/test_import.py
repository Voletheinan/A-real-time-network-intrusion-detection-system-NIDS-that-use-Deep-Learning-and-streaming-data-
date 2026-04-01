#!/usr/bin/env python3
import sys
import os

# Add root to path
root_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if root_dir not in sys.path:
    sys.path.append(root_dir)

try:
    from services.broker_service import BrokerService
    print("Import BrokerService OK")
    b = BrokerService()
    print("BrokerService created OK")
    label, conf = b.predict_traffic([512.5, 10.2, 30.0])
    print(f"Prediction: {label}, Confidence: {conf}")
except Exception as e:
    print(f"Error: {e}")
    import traceback
    traceback.print_exc()