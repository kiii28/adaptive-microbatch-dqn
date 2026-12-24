import argparse
import csv
import os
import time
from datetime import datetime
import numpy as np
import psutil
from confluent_kafka import Consumer, TopicPartition, OFFSET_INVALID


class StreamTelemetry:
    """Membaca state S_t = [arrival_rate_rps, queue_lag, cpu_util_pct, last_latency_ms]."""

    def __init__(self, bootstrap_servers: str = "localhost:9092", topic: str = "sensor-events"):
        self.topic = topic
        self.consumer = Consumer({
            "bootstrap.servers": bootstrap_servers,
            "group.id": "amb-telemetry-probe",
            "enable.auto.commit": False,
        })
        self.partitions = self._discover_partitions()
        self.prev_end_offset = self.get_total_end_offset()
        self.prev_ts = time.perf_counter()

        # Panggilan pertama cpu_percent(interval=None) selalu 0.0 -> jadikan baseline lalu abaikan
        psutil.cpu_percent(interval=None)
        self.cpu_logical = psutil.cpu_count(logical=True) or 1

    def _discover_partitions(self) -> list[TopicPartition]:
        meta = self.consumer.list_topics(self.topic, timeout=10.0)
        topic_meta = meta.topics.get(self.topic)
        if topic_meta is None or topic_meta.error is not None:
            raise RuntimeError(f"Topik '{self.topic}' tidak ditemukan atau bermasalah: {topic_meta}")
        return [TopicPartition(self.topic, p) for p in sorted(topic_meta.partitions.keys())]

    def get_total_end_offset(self) -> int:
        total = 0
        for tp in self.partitions:
            _lo, hi = self.consumer.get_watermark_offsets(tp, timeout=5.0, cached=False)
            if hi != OFFSET_INVALID and hi > 0:
                total += hi
        return total

    def get_group_committed_offset(self, group_id: str) -> int:
        """Opsional: membaca offset committed milik consumer group lain."""
        probe = Consumer({
            "bootstrap.servers": self.consumer._conf if hasattr(self.consumer, "_conf") else "localhost:9092",
            "group.id": group_id,
            "enable.auto.commit": False,
        })
        try:
            committed = probe.committed(self.partitions, timeout=5.0)
            return sum(max(0, tp.offset) for tp in committed if tp.offset != OFFSET_INVALID)
        finally:
            probe.close()

    def sample_state(self, committed_offset: int | None = None, last_latency_ms: float = 0.0) -> dict:
        now = time.perf_counter()
        dt = max(1e-6, now - self.prev_ts)
        end_offset = self.get_total_end_offset()

        delta_msgs = max(0, end_offset - self.prev_end_offset)
        arrival_rate_rps = delta_msgs / dt

        if committed_offset is None:
            queue_lag = 0
        else:
            queue_lag = max(0, end_offset - committed_offset)

        cpu_util_pct = psutil.cpu_percent(interval=None)
        mem_util_pct = psutil.virtual_memory().percent

        self.prev_end_offset = end_offset
        self.prev_ts = now

        return {
            "wall_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "timestamp_ms": time.time_ns() // 1_000_000,
            "dt_s": round(dt, 3),
            "end_offset": end_offset,
            "delta_msgs": delta_msgs,
            "arrival_rate_rps": round(arrival_rate_rps, 2),
            "queue_lag": queue_lag,
            "cpu_util_pct": round(cpu_util_pct, 2),
            "mem_util_pct": round(mem_util_pct, 2),
            "last_latency_ms": round(last_latency_ms, 2),
        }

    def close(self):
        self.consumer.close()


def compute_batch_latency_stats(
    event_timestamps_ms: list[int],
    done_timestamp_ms: int,
    l_max_ms: float = 2500.0,
) -> dict:
    """Menghitung latensi rata-rata, p95, dan jumlah pelanggaran SLA dalam satu batch."""
    if not event_timestamps_ms:
        return {"count": 0, "mean_ms": 0.0, "p95_ms": 0.0, "sla_violated": 0}
    arr = np.maximum(0.0, done_timestamp_ms - np.asarray(event_timestamps_ms, dtype=np.float64))
    return {
        "count": int(arr.size),
        "mean_ms": float(np.mean(arr)),
        "p95_ms": float(np.percentile(arr, 95)),
        "sla_violated": int(np.sum(arr > l_max_ms)),
    }


def main():
    parser = argparse.ArgumentParser(description="Uji mandiri pembacaan telemetri Kafka & CPU")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="sensor-events")
    parser.add_argument("--duration", type=int, default=15, help="Durasi polling (detik)")
    parser.add_argument("--interval", type=float, default=1.0, help="Jeda antar sampel (detik)")
    parser.add_argument("--label", default="probe")
    parser.add_argument("--out-dir", default="logs")
    args = parser.parse_args()

    os.makedirs(args.out_dir, exist_ok=True)
    tel = StreamTelemetry(args.bootstrap_servers, args.topic)
    rows = []

    print(
        f"TELEMETRY_START {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} | "
        f"topic={args.topic} | partisi={len(tel.partitions)} | offset_awal={tel.prev_end_offset:,} | "
        f"logical_cpu={tel.cpu_logical}"
    )

    try:
        t0 = time.perf_counter()
        next_tick = t0 + args.interval
        while time.perf_counter() - t0 < args.duration:
            sleep_s = next_tick - time.perf_counter()
            if sleep_s > 0:
                time.sleep(sleep_s)
            next_tick += args.interval

            snap = tel.sample_state(committed_offset=0, last_latency_ms=0.0)
            rows.append(snap)
            print(
                f"  [{snap['wall_time']}] end_offset={snap['end_offset']:,} | "
                f"rate={snap['arrival_rate_rps']:,.1f} rec/s | cpu={snap['cpu_util_pct']:5.1f}% | "
                f"ram={snap['mem_util_pct']:4.1f}%"
            )
    finally:
        tel.close()

    csv_path = os.path.join(args.out_dir, f"telemetry_{args.label}.csv")
    if rows:
        with open(csv_path, mode="w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
            writer.writeheader()
            writer.writerows(rows)
    print(f"TELEMETRY_END {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} | tersimpan di: {csv_path}")


if __name__ == "__main__":
    main()