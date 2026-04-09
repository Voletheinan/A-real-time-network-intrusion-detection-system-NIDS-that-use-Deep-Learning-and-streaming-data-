from __future__ import annotations

import random
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, Generator, Optional

# Define the feature columns for the simulated network traffic data
FEATURE_COLUMNS = [
    "avg_ipt",
    "bytes_in",
    "bytes_out",
    "dest_ip",
    "dest_port",
    "entropy",
    "num_pkts_in",
    "num_pkts_out",
    "proto",
    "src_ip",
    "src_port",
    "time_end",
    "time_start",
    "total_entropy",
    "duration",
]

# Define the label columns for the simulated network traffic data
@dataclass
class TrafficSimulator:
    malicious_ratio: float = 0.2
    seed: int = 42

    def __post_init__(self) -> None:
        random.seed(self.seed)

    def _base(self) -> Dict[str, float]:
        start_time = time.time()
        duration = random.uniform(0.01, 2.0)
        return {
            "flow_id": str(uuid.uuid4()),
            "event_time": datetime.now(timezone.utc).isoformat(),
            "src_ip": random.randint(1, 255),
            "dest_ip": random.randint(1, 255),
            "src_port": random.randint(1024, 65535),
            "dest_port": random.choice([53, 80, 443, 3389, 8080]),
            "proto": random.choice([1, 6, 17]),
            "time_start": start_time,
            "time_end": start_time + duration,
            "duration": duration,
        }

    def _benign(self) -> Dict[str, float]:
        sample = self._base()
        sample.update(
            {
                "avg_ipt": random.uniform(0.5, 2.0),
                "bytes_in": random.randint(200, 10000),
                "bytes_out": random.randint(300, 40000),
                "entropy": random.uniform(3.0, 6.5),
                "num_pkts_in": random.randint(2, 70),
                "num_pkts_out": random.randint(2, 100),
                "total_entropy": random.uniform(7.0, 11.0),
                "label": 0,
                "label_name": "benign",
            }
        )
        return sample

    def _attack(self) -> Dict[str, float]:
        sample = self._base()
        attack_type = random.choice(["ddos", "portscan", "bruteforce"])
        sample.update(
            {
                "avg_ipt": random.uniform(0.001, 0.2),
                "bytes_in": random.randint(8000, 1500000),
                "bytes_out": random.randint(40, 2000),
                "entropy": random.uniform(0.5, 3.0),
                "num_pkts_in": random.randint(100, 150000),
                "num_pkts_out": random.randint(1, 50),
                "total_entropy": random.uniform(1.5, 7.0),
                "label": 1,
                "label_name": attack_type,
            }
        )
        return sample

    def generate(self, count: Optional[int] = None) -> Generator[Dict[str, float], None, None]:
        produced = 0
        while count is None or produced < count:
            if random.random() < self.malicious_ratio:
                item = self._attack()
            else:
                item = self._benign()

            produced += 1
            yield item
