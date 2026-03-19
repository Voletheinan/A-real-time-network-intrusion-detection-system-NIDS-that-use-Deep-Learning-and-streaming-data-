#!/usr/bin/env python3
"""
Test script for NIDS FastAPI Inference Server.

This script demonstrates how to test the API with both engineered and legacy features.

Usage:
    python test_api.py              # Test with default localhost:8000
    python test_api.py --url http://your-server:8000
"""

import argparse
import json
import time
from typing import Dict

import requests
from requests.exceptions import ConnectionError, Timeout


def test_health(base_url: str) -> bool:
    """Test /health endpoint."""
    try:
        resp = requests.get(f"{base_url}/health", timeout=5)
        if resp.status_code == 200:
            print("✅ Health check passed")
            return True
        else:
            print(f"❌ Health check failed: {resp.status_code}")
            return False
    except ConnectionError:
        print(f"❌ Cannot connect to {base_url}")
        return False


def test_predict_engineered_features(base_url: str) -> bool:
    """Test /predict with engineered features (3-dim)."""
    payload = {
        "features": {
            "packet_size": 512.5,
            "frequency": 10.2,
            "time_window": 30.0,
        }
    }
    
    try:
        resp = requests.post(
            f"{base_url}/predict",
            json=payload,
            headers={"Content-Type": "application/json"},
            timeout=10,
        )
        
        if resp.status_code == 200:
            result = resp.json()
            print("✅ Engineered features prediction:")
            print(f"   Label: {result['predicted_label']}")
            print(f"   Score: {result['attack_score']:.4f}")
            print(f"   Latency: {result['latency_ms']:.2f}ms")
            return True
        else:
            print(f"❌ Prediction failed: {resp.status_code}")
            print(f"   {resp.text}")
            return False
    except Exception as exc:
        print(f"❌ Error: {exc}")
        return False


def test_predict_legacy_features(base_url: str) -> bool:
    """Test /predict with legacy features (15-dim)."""
    payload = {
        "features": {
            "avg_ipt": 0.5,
            "bytes_in": 1024,
            "bytes_out": 2048,
            "dest_ip": "192.168.1.100",
            "dest_port": 443,
            "entropy": 3.5,
            "num_pkts_in": 10,
            "num_pkts_out": 15,
            "proto": 6,
            "src_ip": "192.168.1.50",
            "src_port": 12345,
            "time_end": 1234567890.0,
            "time_start": 1234567860.0,
            "total_entropy": 4.2,
            "duration": 30.0,
        }
    }
    
    try:
        resp = requests.post(
            f"{base_url}/predict",
            json=payload,
            headers={"Content-Type": "application/json"},
            timeout=10,
        )
        
        if resp.status_code == 200:
            result = resp.json()
            print("✅ Legacy 15-dim features prediction:")
            print(f"   Label: {result['predicted_label']}")
            print(f"   Score: {result['attack_score']:.4f}")
            print(f"   Latency: {result['latency_ms']:.2f}ms")
            return True
        else:
            print(f"❌ Prediction failed: {resp.status_code}")
            print(f"   {resp.text}")
            return False
    except Exception as exc:
        print(f"❌ Error: {exc}")
        return False


def test_input_validation(base_url: str) -> bool:
    """Test input validation with NaN value."""
    payload = {
        "features": {
            "packet_size": float("nan"),  # This should be rejected
            "frequency": 10.0,
            "time_window": 30.0,
        }
    }
    
    try:
        resp = requests.post(
            f"{base_url}/predict",
            json=payload,
            headers={"Content-Type": "application/json"},
            timeout=10,
        )
        
        if resp.status_code == 400:
            print("✅ Input validation working (correctly rejected NaN)")
            return True
        elif resp.status_code == 200:
            print("⚠️  NaN was not properly validated (should return 400)")
            return False
        else:
            print(f"❌ Unexpected status: {resp.status_code}")
            return False
    except Exception as exc:
        print(f"❌ Error: {exc}")
        return False


def test_metrics(base_url: str) -> bool:
    """Test /metrics endpoint."""
    try:
        resp = requests.get(f"{base_url}/metrics", timeout=5)
        
        if resp.status_code == 200:
            metrics = resp.json()
            print("✅ Metrics endpoint:")
            print(f"   Inference count: {metrics['inference_count']}")
            print(f"   Avg latency: {metrics['avg_inference_time_ms']:.2f}ms")
            print(f"   Error count: {metrics['error_count']}")
            print(f"   Error rate: {metrics['error_rate']:.4f}")
            return True
        else:
            print(f"❌ Metrics failed: {resp.status_code}")
            return False
    except Exception as exc:
        print(f"❌ Error: {exc}")
        return False


def test_swagger_docs(base_url: str) -> bool:
    """Test Swagger docs availability."""
    try:
        resp = requests.get(f"{base_url}/docs", timeout=5)
        
        if resp.status_code == 200:
            print("✅ Swagger docs available at /docs")
            return True
        else:
            print(f"❌ Docs failed: {resp.status_code}")
            return False
    except Exception as exc:
        print(f"❌ Error: {exc}")
        return False


def stress_test(base_url: str, num_requests: int = 100) -> None:
    """Run stress test with multiple requests."""
    payload = {
        "features": {
            "packet_size": 512.5,
            "frequency": 10.2,
            "time_window": 30.0,
        }
    }
    
    latencies = []
    errors = 0
    
    print(f"\n🔥 Stress test: {num_requests} requests...")
    
    start_time = time.time()
    
    for i in range(num_requests):
        try:
            resp = requests.post(
                f"{base_url}/predict",
                json=payload,
                timeout=10,
            )
            
            if resp.status_code == 200:
                result = resp.json()
                latencies.append(result["latency_ms"])
            else:
                errors += 1
        except Exception:
            errors += 1
        
        # Progress indicator
        if (i + 1) % 10 == 0:
            print(f"  Completed {i + 1}/{num_requests}")
    
    total_time = time.time() - start_time
    
    if latencies:
        avg_latency = sum(latencies) / len(latencies)
        min_latency = min(latencies)
        max_latency = max(latencies)
        throughput = num_requests / total_time
        
        print(f"\n📊 Stress test results:")
        print(f"   Throughput: {throughput:.1f} req/s")
        print(f"   Avg latency: {avg_latency:.2f}ms")
        print(f"   Min latency: {min_latency:.2f}ms")
        print(f"   Max latency: {max_latency:.2f}ms")
        print(f"   Errors: {errors}/{num_requests}")
    else:
        print(f"❌ All requests failed!")


def main():
    """Run all tests."""
    parser = argparse.ArgumentParser(description="Test NIDS FastAPI Inference Server")
    parser.add_argument(
        "--url",
        default="http://localhost:8000",
        help="Base URL of API server (default: http://localhost:8000)",
    )
    parser.add_argument(
        "--stress",
        type=int,
        default=0,
        help="Number of stress test requests (0 = skip stress test)",
    )
    args = parser.parse_args()

    base_url = args.url.rstrip("/")
    
    print(f"🧪 Testing NIDS Inference API at {base_url}\n")
    
    results = []
    
    # Run basic tests
    results.append(("Health Check", test_health(base_url)))
    
    if results[0][1]:  # Only continue if health check passed
        results.append(("Engineered Features", test_predict_engineered_features(base_url)))
        results.append(("Legacy 15-dim Features", test_predict_legacy_features(base_url)))
        results.append(("Input Validation", test_input_validation(base_url)))
        results.append(("Metrics Endpoint", test_metrics(base_url)))
        results.append(("Swagger Docs", test_swagger_docs(base_url)))
    
    # Summary
    print("\n" + "=" * 50)
    print("📋 Test Summary:")
    print("=" * 50)
    
    for test_name, passed in results:
        status = "✅" if passed else "❌"
        print(f"{status} {test_name}")
    
    # Stress test if requested
    if args.stress > 0:
        stress_test(base_url, args.stress)
    
    # Overall result
    total_passed = sum(1 for _, passed in results if passed)
    print(f"\nTotal: {total_passed}/{len(results)} tests passed")
    
    if total_passed == len(results):
        print("🎉 All tests passed!")
    else:
        print(f"⚠️  {len(results) - total_passed} test(s) failed")


if __name__ == "__main__":
    main()
