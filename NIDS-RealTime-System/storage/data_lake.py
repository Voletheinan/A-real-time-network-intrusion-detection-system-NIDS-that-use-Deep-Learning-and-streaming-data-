from __future__ import annotations

from pathlib import Path
from typing import Any, Dict

import pandas as pd


class DataLakeWriter:
    def __init__(self, raw_parquet_path: str, attack_parquet_path: str, feature_parquet_path: str):
        self.raw_path = Path(raw_parquet_path)
        self.attack_path = Path(attack_parquet_path)
        self.feature_path = Path(feature_parquet_path)

        self.raw_path.mkdir(parents=True, exist_ok=True)
        self.attack_path.mkdir(parents=True, exist_ok=True)
        self.feature_path.mkdir(parents=True, exist_ok=True)

    @staticmethod
    def _append_row(path: Path, row: Dict[str, Any]) -> None:
        day_partition = pd.Timestamp.utcnow().strftime("dt=%Y-%m-%d")
        partition_dir = path / day_partition
        partition_dir.mkdir(parents=True, exist_ok=True)
        file_path = partition_dir / "events.parquet"

        df_new = pd.DataFrame([row])
        if file_path.exists():
            df_old = pd.read_parquet(file_path)
            df_out = pd.concat([df_old, df_new], ignore_index=True)
        else:
            df_out = df_new

        df_out.to_parquet(file_path, index=False)

    def write_raw(self, row: Dict[str, Any]) -> None:
        self._append_row(self.raw_path, row)

    def write_attack(self, row: Dict[str, Any]) -> None:
        self._append_row(self.attack_path, row)

    def write_features(self, row: Dict[str, Any]) -> None:
        self._append_row(self.feature_path, row)
