"""
FastAPI backend for the Fraud Detection Dashboard.
Consumes real-time alerts from Kafka (`fraud-alerts`) and exposes REST + SSE endpoints
for the Next.js frontend. Falls back to `output/alerts.csv` when Kafka is offline or empty.
"""

from __future__ import annotations

import asyncio
import csv
import json
import os
import threading
import time
from collections import Counter, deque
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "fraud-alerts")
PROJECT_ROOT = Path(__file__).resolve().parents[2]
CSV_CANDIDATES = [
    PROJECT_ROOT / "output" / "alerts.csv",
    PROJECT_ROOT / "results" / "alerts_run1.csv",
]
GROUND_TRUTH_CANDIDATES = [
    PROJECT_ROOT / "output" / "ground-truth.csv",
    PROJECT_ROOT / "results" / "ground-truth_run1.csv",
]


def count_generated_transactions() -> int:
    """Count live transactions flushed to output/ground-truth.csv by Flink's source."""
    gt_path = next((p for p in GROUND_TRUTH_CANDIDATES if p.exists()), None)
    if gt_path is None:
        return 0
    try:
        count = 0
        with gt_path.open("r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                s = line.strip()
                if s and not s.startswith("accountId"):
                    count += 1
        return count
    except Exception:
        return 0


class AlertStore:
    def __init__(self, maxlen: int = 2000) -> None:
        self._lock = threading.Lock()
        self._alerts: deque[dict[str, Any]] = deque(maxlen=maxlen)
        self._seq = 0
        self._last_tx_count = 0
        self.kafka_connected = False
        self.kafka_error: str | None = None
        self.kafka_last_msg_at: int | None = None
        self.kafka_messages_received = 0
        self.kafka_partition_consumed: dict[int, int] = {}
        self.source = "idle"  # "kafka" | "csv" | "idle"
        self._subscribers: set[asyncio.Queue[dict[str, Any]]] = set()
        self._loop: asyncio.AbstractEventLoop | None = None

    def set_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop

    def _broadcast(self, payload: dict[str, Any]) -> None:
        with self._lock:
            subscribers = list(self._subscribers)
        if self._loop is not None and subscribers:
            for q in subscribers:
                self._loop.call_soon_threadsafe(self._safe_put, q, payload)

    def check_new_run_reset(self) -> tuple[int, bool]:
        """Detect when Flink restarts and overwrites output/ground-truth.csv."""
        tx_count = count_generated_transactions()
        reset_triggered = False
        with self._lock:
            if self._last_tx_count > 20 and tx_count < self._last_tx_count:
                self._alerts.clear()
                reset_triggered = True
            self._last_tx_count = tx_count
        if reset_triggered:
            self._broadcast({"type": "reset"})
        return tx_count, reset_triggered

    def add_alert(self, alert: dict[str, Any], from_kafka: bool = True) -> dict[str, Any]:
        self.check_new_run_reset()
        with self._lock:
            if from_kafka and self.source == "csv":
                self._alerts.clear()
            if from_kafka:
                self.source = "kafka"

            self._seq += 1
            record = {
                "id": self._seq,
                "accountId": int(alert.get("accountId", 0)),
                "amount": round(float(alert.get("amount", 0.0)), 2),
                "ruleId": str(alert.get("ruleId", "UNKNOWN")),
                "timestamp": int(alert.get("timestamp", int(time.time() * 1000))),
            }
            self._alerts.append(record)

        self._broadcast({"type": "alert", "alert": record})
        return record

    @staticmethod
    def _safe_put(q: asyncio.Queue[dict[str, Any]], item: dict[str, Any]) -> None:
        try:
            q.put_nowait(item)
        except asyncio.QueueFull:
            pass

    def load_csv_fallback(self) -> int:
        with self._lock:
            if self.source == "kafka" and len(self._alerts) > 0:
                return 0

        csv_path = next((p for p in CSV_CANDIDATES if p.exists()), None)
        if csv_path is None:
            return 0

        loaded: list[dict[str, Any]] = []
        try:
            with csv_path.open("r", encoding="utf-8", newline="") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    if not row.get("accountId") or row["accountId"] == "accountId":
                        continue
                    loaded.append(
                        {
                            "accountId": int(float(row["accountId"])),
                            "amount": round(float(row["amount"]), 2),
                            "ruleId": str(row["ruleId"]).strip(),
                            "timestamp": int(float(row["timestamp"])),
                        }
                    )
        except Exception:
            return 0

        if not loaded:
            return 0

        with self._lock:
            if self.source == "kafka" and len(self._alerts) > 0:
                return 0
            self._alerts.clear()
            self._seq = 0
            for item in loaded[-self._alerts.maxlen :]:
                self._seq += 1
                item["id"] = self._seq
                self._alerts.append(item)
            self.source = "csv"
            return len(self._alerts)

    def clear(self) -> None:
        with self._lock:
            self._alerts.clear()
            if not self.kafka_connected:
                self.source = "idle"

    def _filter_by_window(self, items: list[dict[str, Any]], window: str) -> list[dict[str, Any]]:
        if window != "5m" or not items:
            return items
        ref_ts = int(time.time() * 1000) if self.source == "kafka" else max(a["timestamp"] for a in items)
        cutoff = ref_ts - 5 * 60 * 1000
        return [a for a in items if a["timestamp"] >= cutoff]

    def get_alerts(
        self,
        limit: int = 50,
        rule: str | None = None,
        window: str = "all",
    ) -> list[dict[str, Any]]:
        with self._lock:
            items = list(self._alerts)
        items = self._filter_by_window(items, window)
        items.reverse()  # newest first
        if rule and rule != "ALL":
            items = [a for a in items if a["ruleId"] == rule]
        return items[:limit]

    def get_summary(self, window: str = "all") -> dict[str, Any]:
        tx_count, _ = self.check_new_run_reset()
        with self._lock:
            raw_items = list(self._alerts)
            kafka_connected = self.kafka_connected
            source = self.source

        items = self._filter_by_window(raw_items, window)

        by_rule = Counter(a["ruleId"] for a in items)
        rule_counts = {
            "R1": by_rule.get("R1", 0),
            "R2": by_rule.get("R2", 0),
            "R3": by_rule.get("R3", 0),
            "R4": by_rule.get("R4", 0),
        }
        for k, v in by_rule.items():
            if k not in rule_counts:
                rule_counts[k] = v

        flagged_accounts = len({a["accountId"] for a in items})
        total_amount = round(sum(a["amount"] for a in items), 2)
        avg_amount = round(total_amount / len(items), 2) if items else 0.0
        top_rule = max(rule_counts.items(), key=lambda kv: kv[1])[0] if items else "-"

        # Top flagged accounts
        acc_stats: dict[int, dict[str, Any]] = {}
        for a in items:
            acc = a["accountId"]
            entry = acc_stats.get(acc)
            if entry is None:
                entry = {"accountId": acc, "count": 0, "totalAmount": 0.0, "rules": set()}
                acc_stats[acc] = entry
            entry["count"] += 1
            entry["totalAmount"] += a["amount"]
            entry["rules"].add(a["ruleId"])

        top_accounts = [
            {
                "accountId": e["accountId"],
                "count": e["count"],
                "totalAmount": round(e["totalAmount"], 2),
                "rules": sorted(e["rules"]),
            }
            for e in sorted(
                acc_stats.values(),
                key=lambda x: (x["count"], x["totalAmount"]),
                reverse=True,
            )[:6]
        ]

        # Time-series buckets (up to 20 evenly spaced buckets across current alert span)
        timeline: list[dict[str, Any]] = []
        if items:
            sorted_items = sorted(items, key=lambda x: x["timestamp"])
            min_ts = sorted_items[0]["timestamp"]
            max_ts = sorted_items[-1]["timestamp"]
            span = max(max_ts - min_ts, 1)
            bucket_count = min(20, max(6, len(sorted_items)))
            if span < 1000:
                bucket_count = min(len(sorted_items), 10)
            bucket_ms = max(span / bucket_count, 1.0)
            buckets = [{"ts": int(min_ts + i * bucket_ms), "count": 0, "amount": 0.0} for i in range(bucket_count)]
            for a in sorted_items:
                idx = int((a["timestamp"] - min_ts) / bucket_ms)
                if idx >= bucket_count:
                    idx = bucket_count - 1
                buckets[idx]["count"] += 1
                buckets[idx]["amount"] = round(buckets[idx]["amount"] + a["amount"], 2)
            timeline = buckets

        return {
            "totalTransactions": tx_count,
            "totalAlerts": len(items),
            "flaggedAccounts": flagged_accounts,
            "totalAmount": total_amount,
            "avgAmount": avg_amount,
            "topRule": top_rule,
            "byRule": rule_counts,
            "topAccounts": top_accounts,
            "timeline": timeline,
            "kafkaConnected": kafka_connected,
            "source": source,
            "lastUpdated": int(time.time() * 1000),
        }

    def subscribe(self) -> asyncio.Queue[dict[str, Any]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=200)
        with self._lock:
            self._subscribers.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue[dict[str, Any]]) -> None:
        with self._lock:
            self._subscribers.discard(q)


store = AlertStore()
stop_event = threading.Event()


def kafka_worker() -> None:
    try:
        from kafka import KafkaConsumer
    except ImportError:
        store.kafka_connected = False
        return

    while not stop_event.is_set():
        consumer = None
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=[KAFKA_BOOTSTRAP],
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                group_id=f"fraud-dashboard-{int(time.time())}",
                consumer_timeout_ms=1000,
                request_timeout_ms=5000,
                value_deserializer=lambda x: json.loads(x.decode("utf-8")),
            )
            store.kafka_connected = True
            store.kafka_error = None

            while not stop_event.is_set():
                records = consumer.poll(timeout_ms=500)
                for tp, messages in records.items():
                    for msg in messages:
                        if isinstance(msg.value, dict):
                            store.kafka_messages_received += 1
                            store.kafka_last_msg_at = int(time.time() * 1000)
                            store.kafka_partition_consumed[tp.partition] = msg.offset + 1
                            store.add_alert(msg.value, from_kafka=True)
        except Exception as exc:
            store.kafka_connected = False
            store.kafka_error = str(exc)
            stop_event.wait(3.0)
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    pass


@asynccontextmanager
async def lifespan(_app: FastAPI):
    store.set_loop(asyncio.get_running_loop())
    store.load_csv_fallback()
    worker = threading.Thread(target=kafka_worker, daemon=True)
    worker.start()
    yield
    stop_event.set()


app = FastAPI(title="Fraud Detection Dashboard API", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000", "http://127.0.0.1:3000"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/api/health")
def health() -> dict[str, Any]:
    summary = store.get_summary()
    return {
        "status": "ok",
        "kafkaConnected": summary["kafkaConnected"],
        "source": summary["source"],
        "totalAlerts": summary["totalAlerts"],
    }


def _probe_kafka() -> dict[str, Any]:
    checked_at = int(time.time() * 1000)
    base = {
        "connected": False,
        "broker": KAFKA_BOOTSTRAP,
        "topic": KAFKA_TOPIC,
        "topicExists": False,
        "partitionCount": 0,
        "partitions": [],
        "totalTopicMessages": 0,
        "messagesReceived": store.kafka_messages_received,
        "lastMessageAt": store.kafka_last_msg_at,
        "checkedAt": checked_at,
        "error": None,
    }
    try:
        from kafka import KafkaConsumer, TopicPartition
    except ImportError:
        base["error"] = "kafka-python not installed"
        return base

    probe = None
    try:
        probe = KafkaConsumer(
            bootstrap_servers=[KAFKA_BOOTSTRAP],
            request_timeout_ms=3000,
        )
        topics = probe.topics()
        base["connected"] = True
        if KAFKA_TOPIC in topics:
            base["topicExists"] = True
            pids = sorted(probe.partitions_for_topic(KAFKA_TOPIC) or [])
            tps = [TopicPartition(KAFKA_TOPIC, p) for p in pids]
            end_offsets = probe.end_offsets(tps) if tps else {}
            partitions = []
            total_msgs = 0
            for tp in tps:
                end_off = int(end_offsets.get(tp, 0))
                consumed = int(store.kafka_partition_consumed.get(tp.partition, 0))
                total_msgs += end_off
                partitions.append(
                    {
                        "partition": tp.partition,
                        "endOffset": end_off,
                        "consumed": consumed,
                    }
                )
            base["partitionCount"] = len(partitions)
            base["partitions"] = partitions
            base["totalTopicMessages"] = total_msgs
    except Exception as exc:
        base["error"] = str(exc)
    finally:
        if probe is not None:
            try:
                probe.close()
            except Exception:
                pass
    return base


@app.get("/api/kafka")
def get_kafka_status() -> dict[str, Any]:
    return _probe_kafka()


@app.get("/api/summary")
def get_summary(window: str = Query(default="all")) -> dict[str, Any]:
    return store.get_summary(window=window)


@app.get("/api/alerts")
def get_alerts(
    limit: int = Query(default=50, ge=1, le=500),
    rule: str = Query(default="ALL"),
    window: str = Query(default="all"),
) -> dict[str, Any]:
    return {
        "items": store.get_alerts(limit=limit, rule=rule, window=window),
        "summary": store.get_summary(window=window),
    }


def _compute_metrics(
    gt_rows: list[dict[str, Any]],
    alert_rows: list[dict[str, Any]],
    tolerance_ms: int = 500,
) -> dict[str, Any]:
    """1-to-1 nearest-neighbor bipartite matching matching scripts/evaluate.py."""
    by_account: dict[int, list[int]] = {}
    for idx, row in enumerate(gt_rows):
        by_account.setdefault(row["accountId"], []).append(idx)

    claimed: set[int] = set()
    detected = [0] * len(gt_rows)

    for alert in sorted(alert_rows, key=lambda a: a["timestamp"]):
        candidates = by_account.get(alert["accountId"], [])
        best_idx = -1
        best_diff = tolerance_ms
        for idx in candidates:
            if idx in claimed:
                continue
            diff = abs(gt_rows[idx]["timestamp"] - alert["timestamp"])
            if diff < best_diff:
                best_diff = diff
                best_idx = idx
        if best_idx != -1:
            detected[best_idx] = 1
            claimed.add(best_idx)

    tp = fp = fn = tn = 0
    for idx, row in enumerate(gt_rows):
        lbl = row["expectedLabel"]
        det = detected[idx]
        if lbl == 1 and det == 1:
            tp += 1
        elif lbl == 1 and det == 0:
            fn += 1
        elif lbl == 0 and det == 1:
            fp += 1
        else:
            tn += 1

    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) else 0.0

    return {
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "precision": round(precision * 100, 2),
        "recall": round(recall * 100, 2),
        "f1": round(f1 * 100, 2),
        "alertCount": len(alert_rows),
    }


@app.get("/api/evaluation")
def get_evaluation() -> dict[str, Any]:
    gt_path = next((p for p in GROUND_TRUTH_CANDIDATES if p.exists()), None)
    alerts_path = next((p for p in CSV_CANDIDATES if p.exists()), None)
    if gt_path is None:
        return {"available": False, "source": "none", "overall": None, "byRule": []}

    gt_rows: list[dict[str, Any]] = []
    with gt_path.open("r", encoding="utf-8", errors="ignore", newline="") as f:
        for row in csv.DictReader(f):
            if not row.get("accountId") or row["accountId"] == "accountId":
                continue
            try:
                gt_rows.append(
                    {
                        "accountId": int(float(row["accountId"])),
                        "timestamp": int(float(row["timestamp"])),
                        "expectedLabel": int(float(row["expectedLabel"])),
                    }
                )
            except (ValueError, TypeError):
                continue

    alert_rows: list[dict[str, Any]] = []
    if alerts_path is not None:
        with alerts_path.open("r", encoding="utf-8", errors="ignore", newline="") as f:
            for row in csv.DictReader(f):
                if not row.get("accountId") or row["accountId"] == "accountId":
                    continue
                try:
                    alert_rows.append(
                        {
                            "accountId": int(float(row["accountId"])),
                            "ruleId": str(row["ruleId"]).strip(),
                            "timestamp": int(float(row["timestamp"])),
                        }
                    )
                except (ValueError, TypeError):
                    continue

    overall = _compute_metrics(gt_rows, alert_rows)
    fraud_count = sum(1 for r in gt_rows if r["expectedLabel"] == 1)
    overall["totalGroundTruth"] = len(gt_rows)
    overall["fraudCount"] = fraud_count
    overall["normalCount"] = len(gt_rows) - fraud_count

    rule_ids = sorted({a["ruleId"] for a in alert_rows} | {"R1", "R2", "R3", "R4"})
    by_rule = []
    for rid in rule_ids:
        subset = [a for a in alert_rows if a["ruleId"] == rid]
        metrics = _compute_metrics(gt_rows, subset)
        metrics["ruleId"] = rid
        by_rule.append(metrics)

    source_label = "output" if gt_path.parent.name == "output" else "results"
    return {
        "available": len(gt_rows) > 0,
        "source": source_label,
        "overall": overall,
        "byRule": by_rule,
    }


@app.post("/api/clear")
def clear_alerts() -> dict[str, Any]:
    store.clear()
    return {"cleared": True, "summary": store.get_summary()}


@app.post("/api/reload-csv")
def reload_csv() -> dict[str, Any]:
    count = store.load_csv_fallback()
    return {"loaded": count, "summary": store.get_summary()}


@app.get("/api/stream")
async def stream_alerts(window: str = Query(default="all")):
    q = store.subscribe()

    async def event_generator():
        try:
            init_payload = json.dumps(
                {"type": "init", "summary": store.get_summary(window=window)},
            )
            yield f"data: {init_payload}\n\n"

            while True:
                try:
                    event = await asyncio.wait_for(q.get(), timeout=2.0)
                    event_type = event.get("type", "alert")
                    payload = json.dumps(
                        {
                            "type": event_type,
                            "alert": event.get("alert"),
                            "summary": store.get_summary(window=window),
                        }
                    )
                    yield f"data: {payload}\n\n"
                except asyncio.TimeoutError:
                    ping = json.dumps(
                        {"type": "heartbeat", "summary": store.get_summary(window=window)}
                    )
                    yield f"data: {ping}\n\n"
        finally:
            store.unsubscribe(q)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
        },
    )
