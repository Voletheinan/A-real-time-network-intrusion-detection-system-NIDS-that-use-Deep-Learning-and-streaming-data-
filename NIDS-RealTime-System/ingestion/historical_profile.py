from __future__ import annotations

import glob
import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, Sequence

import pandas as pd

from ml.model.features import FEATURE_COLUMNS


logger = logging.getLogger("ingestion.historical_profile")

# Define supported file suffixes for dataset files
SUPPORTED_SUFFIXES = {".csv", ".parquet"}
RAW_LABEL_COLUMN = "label"
LABEL_NAME_COLUMN = "label_name"


def _as_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _as_optional_float(value: Any) -> float | None:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    if pd.isna(result):
        return None
    return result


def _normalize_label(raw_label: Any, raw_label_name: Any = None) -> tuple[int, str]:
    label_text = str(raw_label_name if raw_label_name is not None else raw_label).strip().lower()

    if not label_text:
        numeric = _as_float(raw_label, 0.0)
        return (1 if numeric >= 1.0 else 0, "malicious" if numeric >= 1.0 else "benign")

    benign_labels = {"0", "benign", "normal", "normal traffic"}
    if label_text in benign_labels:
        return 0, "benign"
    if label_text == "outlier":
        return 0, "outlier"
    return 1, label_text

# Determine appropriate divisor for time-based features to convert to seconds, based on magnitude
def _timestamp_divisor(value: float) -> float:
    magnitude = abs(value)
    if magnitude >= 1e14:
        return 1_000_000.0
    if magnitude >= 1e11:
        return 1_000.0
    return 1.0

# Infer time divisor based on duration and time_end relative to current_time_start, with fallbacks
def _infer_time_divisor(row: Dict[str, Any], current_time_start: float | None) -> float:
    duration = _as_optional_float(row.get("duration"))
    time_end = _as_optional_float(row.get("time_end"))

    if (
        current_time_start is not None
        and time_end is not None
        and duration is not None
        and duration > 0
        and time_end >= current_time_start
    ):
        raw_duration = time_end - current_time_start
        if raw_duration > 0:
            ratio = raw_duration / duration
            if ratio >= 1e5:
                return 1_000_000.0
            if ratio >= 1e2:
                return 1_000.0

    if current_time_start is None:
        return 1.0
    return _timestamp_divisor(current_time_start)

# Resolve dataset paths with support for directories and glob patterns, filtering for supported file types
def resolve_dataset_paths(dataset_paths: Sequence[str]) -> list[Path]:
    resolved: list[Path] = []

    for raw_path in dataset_paths:
        if not raw_path:
            continue

        matches: list[Path] = []
        if any(token in raw_path for token in "*?[]"):
            matches = [
                Path(match)
                for match in glob.glob(raw_path, recursive=True)
                if Path(match).is_file() and Path(match).suffix.lower() in SUPPORTED_SUFFIXES
            ]
        else:
            path = Path(raw_path)
            if path.is_dir():
                matches = [
                    candidate
                    for candidate in sorted(path.rglob("*"))
                    if candidate.is_file() and candidate.suffix.lower() in SUPPORTED_SUFFIXES
                ]
            elif path.is_file() and path.suffix.lower() in SUPPORTED_SUFFIXES:
                matches = [path]

        resolved.extend(matches)

    deduped: list[Path] = []
    seen: set[Path] = set()
    for path in resolved:
        normalized = path.resolve()
        if normalized in seen:
            continue
        deduped.append(normalized)
        seen.add(normalized)

    if not deduped:
        raise FileNotFoundError(f"No CSV/Parquet files found for dataset paths: {list(dataset_paths)}")

    return deduped


@dataclass(frozen=True)
class ReplayRecord:
    payload: Dict[str, Any]
    gap_seconds: float


class HistoricalProfileSource:
    """Replay historical network traffic timing from CSV/Parquet files."""

    def __init__(
        self,
        dataset_paths: Sequence[str],
        *,
        replay_speed: float = 1.0,
        chunk_size: int = 50_000,
        loop_forever: bool = False,
        max_gap_seconds: float | None = None,
    ) -> None:
        if replay_speed <= 0:
            raise ValueError("replay_speed must be > 0")
        if chunk_size <= 0:
            raise ValueError("chunk_size must be > 0")

        self.files = resolve_dataset_paths(dataset_paths)
        self.replay_speed = float(replay_speed)
        self.chunk_size = int(chunk_size)
        self.loop_forever = bool(loop_forever)
        self.max_gap_seconds = float(max_gap_seconds) if max_gap_seconds is not None else None
        self.required_columns = list(FEATURE_COLUMNS) + [RAW_LABEL_COLUMN, LABEL_NAME_COLUMN]

    def describe(self) -> Dict[str, Any]:
        return {
            "files": [str(path) for path in self.files],
            "replay_speed": self.replay_speed,
            "chunk_size": self.chunk_size,
            "loop_forever": self.loop_forever,
            "max_gap_seconds": self.max_gap_seconds,
        }

    def iter_replay_records(self, count: int | None = None) -> Iterator[ReplayRecord]:
        produced = 0

        while True:
            previous_time_start: float | None = None
            rows_seen = 0

            for dataset_file in self.files:
                for row in self._iter_rows(dataset_file):
                    rows_seen += 1
                    current_time_start = _as_optional_float(row.get("time_start"))

                    gap_seconds = 0.0
                    if previous_time_start is not None and current_time_start is not None:
                        raw_gap = max(current_time_start - previous_time_start, 0.0)
                        gap_seconds = raw_gap / _infer_time_divisor(row, current_time_start)
                        gap_seconds = gap_seconds / self.replay_speed
                        if self.max_gap_seconds is not None:
                            gap_seconds = min(gap_seconds, self.max_gap_seconds)

                    previous_time_start = current_time_start if current_time_start is not None else previous_time_start

                    yield ReplayRecord(payload=row, gap_seconds=gap_seconds)
                    produced += 1

                    if count is not None and produced >= count:
                        return

            if rows_seen == 0 or not self.loop_forever:
                return

    def materialize_event(self, row: Dict[str, Any], sequence_number: int) -> Dict[str, Any]:
        label, label_name = _normalize_label(row.get(RAW_LABEL_COLUMN), row.get(LABEL_NAME_COLUMN))
        event = {
            feature: _as_float(row.get(feature), 0.0)
            for feature in FEATURE_COLUMNS
        }
        event.update(
            {
                "flow_id": f"profile-{sequence_number}-{uuid.uuid4().hex[:12]}",
                "event_time": datetime.now(timezone.utc).isoformat(),
                "label": label,
                "label_name": label_name,
                "profile_mode": "historical_profile",
                "profile_source": row.get("profile_source"),
                "profile_label": row.get("profile_label"),
            }
        )
        return event

    def _iter_rows(self, dataset_file: Path) -> Iterator[Dict[str, Any]]:
        logger.info("Loading traffic profile from %s", dataset_file)

        if dataset_file.suffix.lower() == ".csv":
            yield from self._iter_csv_rows(dataset_file)
            return

        yield from self._iter_parquet_rows(dataset_file)

    def _iter_csv_rows(self, dataset_file: Path) -> Iterator[Dict[str, Any]]:
        usecols = lambda name: name in self.required_columns
        reader = pd.read_csv(
            dataset_file,
            usecols=usecols,
            chunksize=self.chunk_size,
            low_memory=False,
        )

        for chunk in reader:
            yield from self._iter_chunk_rows(chunk, dataset_file)

    def _iter_parquet_rows(self, dataset_file: Path) -> Iterator[Dict[str, Any]]:
        try:
            frame = pd.read_parquet(dataset_file, columns=self.required_columns)
        except Exception:
            frame = pd.read_parquet(dataset_file)
        yield from self._iter_chunk_rows(frame, dataset_file)

    def _iter_chunk_rows(self, chunk: pd.DataFrame, dataset_file: Path) -> Iterator[Dict[str, Any]]:
        frame = chunk.copy()
        for column in self.required_columns:
            if column not in frame.columns:
                frame[column] = None

        for row in frame[self.required_columns].to_dict("records"):
            row["profile_source"] = dataset_file.name
            row["profile_label"] = row.get(LABEL_NAME_COLUMN) or row.get(RAW_LABEL_COLUMN)
            yield row
