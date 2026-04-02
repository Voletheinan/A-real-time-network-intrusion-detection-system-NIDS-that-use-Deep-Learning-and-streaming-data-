"""FastAPI service that executes lab attack jobs against the gateway."""

from __future__ import annotations

import logging
import os
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Literal, Optional
from uuid import uuid4

import requests
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)s | attacker | %(message)s",
)
logger = logging.getLogger("lab.attacker")


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class AttackJobCreateRequest(BaseModel):
    target_asset_id: str = Field(min_length=1)
    target_name: str = Field(min_length=1)
    target_url: str = Field(min_length=1)
    target_ip: Optional[str] = None
    target_port: int = Field(default=80, ge=1, le=65535)
    attack_type: Literal["http_flood"] = "http_flood"
    rate: int = Field(ge=1, le=1000)
    duration_seconds: int = Field(ge=1, le=3600)
    method: Literal["GET"] = "GET"


class AttackJobRecord(BaseModel):
    job_id: str
    target_asset_id: str
    target_name: str
    target_url: str
    target_ip: Optional[str] = None
    target_port: int
    attack_type: str
    rate: int
    duration_seconds: int
    method: str
    status: str
    created_at: str
    started_at: Optional[str] = None
    completed_at: Optional[str] = None
    stop_requested: bool = False
    total_requests: int = 0
    success_count: int = 0
    error_count: int = 0
    last_error: Optional[str] = None


class AttackJobState:
    def __init__(self, record: AttackJobRecord) -> None:
        self.record = record
        self.stop_event = threading.Event()
        self.thread: Optional[threading.Thread] = None


app = FastAPI(title="Lab Attacker Service", version="0.1.0")
_jobs: dict[str, AttackJobState] = {}
_jobs_lock = threading.Lock()


def _serialize_jobs() -> list[dict]:
    with _jobs_lock:
        jobs = [state.record.model_dump() for state in _jobs.values()]
    jobs.sort(key=lambda item: item["created_at"], reverse=True)
    return jobs


def _update_job(job_id: str, **fields: object) -> None:
    with _jobs_lock:
        state = _jobs.get(job_id)
        if not state:
            return
        for key, value in fields.items():
            setattr(state.record, key, value)


def _record_request_result(job_id: str, future: Future[None]) -> None:
    try:
        future.result()
    except Exception as exc:  # pragma: no cover - exercised in runtime
        with _jobs_lock:
            state = _jobs.get(job_id)
            if not state:
                return
            state.record.error_count += 1
            state.record.last_error = str(exc)
    else:
        with _jobs_lock:
            state = _jobs.get(job_id)
            if not state:
                return
            state.record.success_count += 1


def _send_http_request(target_url: str, method: str, timeout_seconds: float) -> None:
    response = requests.request(method=method, url=target_url, timeout=timeout_seconds)
    response.raise_for_status()


def _run_attack_job(job_id: str, payload: AttackJobCreateRequest) -> None:
    _update_job(job_id, status="running", started_at=_utc_now())
    logger.info(
        "Starting attack job | job_id=%s | target=%s | type=%s | rate=%s | duration=%ss",
        job_id,
        payload.target_url,
        payload.attack_type,
        payload.rate,
        payload.duration_seconds,
    )

    max_workers = max(1, min(payload.rate, 32))
    request_timeout = min(5.0, max(1.0, float(payload.duration_seconds)))
    deadline = time.perf_counter() + payload.duration_seconds
    interval = 1.0 / payload.rate
    next_dispatch = time.perf_counter()
    pending: set[Future[None]] = set()

    try:
        with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix=f"attack-{job_id[:8]}") as executor:
            while time.perf_counter() < deadline:
                with _jobs_lock:
                    state = _jobs.get(job_id)
                    if state is None:
                        return
                    if state.stop_event.is_set():
                        break

                now = time.perf_counter()
                if now < next_dispatch:
                    time.sleep(min(next_dispatch - now, 0.05))
                    continue

                pending = {future for future in pending if not future.done()}
                future = executor.submit(
                    _send_http_request,
                    payload.target_url,
                    payload.method,
                    request_timeout,
                )
                future.add_done_callback(lambda done_future, current_job_id=job_id: _record_request_result(current_job_id, done_future))
                pending.add(future)

                with _jobs_lock:
                    state = _jobs.get(job_id)
                    if state is None:
                        return
                    state.record.total_requests += 1

                next_dispatch += interval

            for future in list(pending):
                try:
                    future.result()
                except Exception:
                    pass

        with _jobs_lock:
            state = _jobs.get(job_id)
            if state is None:
                return
            final_status = "stopped" if state.stop_event.is_set() else "completed"
            state.record.status = final_status
            state.record.completed_at = _utc_now()
        logger.info("Attack job finished | job_id=%s | status=%s", job_id, final_status)
    except Exception as exc:  # pragma: no cover - exercised in runtime
        logger.exception("Attack job failed | job_id=%s", job_id)
        _update_job(job_id, status="failed", completed_at=_utc_now(), last_error=str(exc))


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/jobs")
def list_jobs() -> list[dict]:
    return _serialize_jobs()


@app.delete("/jobs")
def clear_job_history() -> dict[str, int]:
    removed = 0
    retained_active = 0

    with _jobs_lock:
        for job_id in list(_jobs.keys()):
            state = _jobs[job_id]
            if state.record.status in {"queued", "running"}:
                retained_active += 1
                continue

            del _jobs[job_id]
            removed += 1

    logger.info(
        "Cleared attack history | removed=%s | retained_active=%s",
        removed,
        retained_active,
    )
    return {"removed": removed, "retained_active": retained_active}


@app.post("/jobs", response_model=AttackJobRecord, status_code=201)
def create_job(payload: AttackJobCreateRequest) -> AttackJobRecord:
    job_id = str(uuid4())
    record = AttackJobRecord(
        job_id=job_id,
        target_asset_id=payload.target_asset_id,
        target_name=payload.target_name,
        target_url=payload.target_url,
        target_ip=payload.target_ip,
        target_port=payload.target_port,
        attack_type=payload.attack_type,
        rate=payload.rate,
        duration_seconds=payload.duration_seconds,
        method=payload.method,
        status="queued",
        created_at=_utc_now(),
    )
    state = AttackJobState(record=record)

    with _jobs_lock:
        _jobs[job_id] = state

    state.thread = threading.Thread(
        target=_run_attack_job,
        args=(job_id, payload),
        name=f"attack-job-{job_id[:8]}",
        daemon=True,
    )
    state.thread.start()
    return record


@app.post("/jobs/{job_id}/stop", response_model=AttackJobRecord)
def stop_job(job_id: str) -> AttackJobRecord:
    with _jobs_lock:
        state = _jobs.get(job_id)
        if state is None:
            raise HTTPException(status_code=404, detail="Attack job not found")

        if state.record.status in {"completed", "failed", "stopped"}:
            return state.record

        state.stop_event.set()
        state.record.stop_requested = True

    logger.info("Stop requested for attack job | job_id=%s", job_id)
    with _jobs_lock:
        return _jobs[job_id].record
