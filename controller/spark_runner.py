from __future__ import annotations
import argparse
import json
import os
import time
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


import errno, json, os, time

def atomic_write_json(path: str, payload: dict, retries: int = 20, base_sleep_s: float = 0.005) -> bool:
    tmp = f"{path}.{os.getpid()}.{time.time_ns()}.tmp"
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f)
        f.flush()
        os.fsync(f.fileno())

    last_err = None
    for attempt in range(retries):
        try:
            os.replace(tmp, path)
            return True
        except OSError as e:
            if e.errno in (errno.EACCES, errno.EPERM, errno.EBUSY) or isinstance(e, PermissionError):
                last_err = e
                time.sleep(base_sleep_s * (1 + attempt * 0.5))
                continue
            raise

    # Bersihkan file temp jika semua retry gagal; jangan langsung crash stream untuk telemetry non-kritis
    try:
        os.remove(tmp)
    except OSError:
        pass
    print(f"WARN: atomic_write_json skipped after {retries} retries for {path}: {last_err}", flush=True)
    return False

def read_command(path: str) -> dict | None:
    if not os.path.exists(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, json.JSONDecodeError):
        return None


def parse_end_offset_sum(last_progress: dict | None, topic: str) -> int | None:
    if not last_progress:
        return None
    sources = last_progress.get("sources") or []
    if not sources:
        return None
    raw = sources[0].get("endOffset")
    if not raw:
        return None
    try:
        parsed = json.loads(raw) if isinstance(raw, str) else raw
        part_map = parsed.get(topic, {})
        if not isinstance(part_map, dict):
            return None
        return int(sum(int(v) for v in part_map.values()))
    except Exception:
        return None


def main() -> None:
    parser = argparse.ArgumentParser(description="Spark Structured Streaming Adaptive Micro-Batch Runner")
    parser.add_argument("--bootstrap-servers", default="kafka:19092")
    parser.add_argument("--topic", default="sensor-events")
    parser.add_argument("--initial-interval-ms", type=int, default=1000)
    parser.add_argument("--max-offsets-per-trigger", type=int, default=100000)
    parser.add_argument("--l-max-ms", type=float, default=2500.0)
    parser.add_argument("--ipc-dir", default="/app/logs/ipc")
    parser.add_argument("--checkpoint-dir", default="/tmp/amb_spark_ckpt")
    parser.add_argument("--max-runtime-s", type=int, default=300)
    args = parser.parse_args()

    os.makedirs(args.ipc_dir, exist_ok=True)
    cmd_path = os.path.join(args.ipc_dir, "command.json")
    status_path = os.path.join(args.ipc_dir, "spark_status.json")

    spark = (
        SparkSession.builder
        .appName("amb-dqn-streaming")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.streaming.metricsEnabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", str(args.max_offsets_per_trigger))
        .load()
        .select(
            F.col("key").cast("string").alias("msg_key"),
            F.col("value").cast("string").alias("payload"),
            F.col("partition").alias("part_id"),
            F.col("offset").alias("msg_offset"),
            (F.col("timestamp").cast("double") * 1000.0).alias("event_ts_ms"),
        )
    )

    state = {
        "batch_id": -1,
        "processed_offset": 0,
        "last_num_rows": 0,
        "total_rows": 0,
        "last_mean_latency_ms": 0.0,
        "last_p95_latency_ms": 0.0,
        "last_sla_violated": 0,
        "total_sla_violated": 0,
        "last_batch_duration_ms": 0.0,
        "switch_count": 0,
        "last_switch_overhead_ms": 0.0,
        "total_switch_overhead_ms": 0.0,
        "current_interval_ms": args.initial_interval_ms,
        "cmd_seq": 0,
    }

    def process_batch(batch_df, batch_id: int) -> None:
        t0 = time.perf_counter()
        done_ms = float(time.time_ns() // 1_000_000)
        lat_col = F.greatest(F.lit(0.0), F.lit(done_ms) - F.col("event_ts_ms"))
        row = batch_df.agg(
            F.count("*").alias("cnt"),
            F.avg(lat_col).alias("mean_lat"),
            F.expr(
                "percentile_approx(greatest(0.0, {:.3f} - event_ts_ms), 0.95)".format(done_ms)
            ).alias("p95_lat"),
            F.sum(F.when(lat_col > F.lit(args.l_max_ms), 1).otherwise(0)).alias("sla_viol"),
            F.max("msg_offset").alias("max_off"),
        ).collect()[0]

        cnt = int(row["cnt"] or 0)
        dur_ms = (time.perf_counter() - t0) * 1000.0
        state["batch_id"] = int(batch_id)
        state["last_num_rows"] = cnt
        state["total_rows"] += cnt
        state["last_batch_duration_ms"] = round(dur_ms, 2)

        if cnt > 0:
            viol = int(row["sla_viol"] or 0)
            state["last_mean_latency_ms"] = round(float(row["mean_lat"] or 0.0), 2)
            state["last_p95_latency_ms"] = round(float(row["p95_lat"] or 0.0), 2)
            state["last_sla_violated"] = viol
            state["total_sla_violated"] += viol
        else:
            state["last_mean_latency_ms"] = 0.0
            state["last_p95_latency_ms"] = 0.0
            state["last_sla_violated"] = 0

    def start_query(interval_ms: int):
        return (
            kafka_df.writeStream
            .foreachBatch(process_batch)
            .option("checkpointLocation", args.checkpoint_dir)
            .trigger(processingTime=f"{interval_ms} milliseconds")
            .start()
        )

    def publish_status(ready: bool = True, stopped: bool = False) -> None:
        atomic_write_json(status_path, {
            "wall_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "timestamp_ms": time.time_ns() // 1_000_000,
            "ready": ready,
            "stopped": stopped,
            **state,
        })

    def refresh_offset(q) -> None:
        off = parse_end_offset_sum(q.lastProgress, args.topic)
        if off is not None and off > state["processed_offset"]:
            state["processed_offset"] = off

    query = start_query(args.initial_interval_ms)
    time.sleep(2.0)
    refresh_offset(query)
    publish_status(ready=True, stopped=False)
    print(
        f"SPARK_READY {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} | "
        f"topic={args.topic} | interval={args.initial_interval_ms}ms | ckpt={args.checkpoint_dir}",
        flush=True,
    )

    t_start = time.perf_counter()
    try:
        while (time.perf_counter() - t_start) < args.max_runtime_s:
            refresh_offset(query)
            publish_status(ready=True, stopped=False)

            cmd = read_command(cmd_path)
            if cmd and int(cmd.get("seq", 0)) > state["cmd_seq"]:
                state["cmd_seq"] = int(cmd["seq"])
                if cmd.get("stop", False):
                    break
                new_ms = int(cmd.get("interval_ms", state["current_interval_ms"]))
                if new_ms != state["current_interval_ms"]:
                    tsw0 = time.perf_counter()
                    query.stop()
                    query = start_query(new_ms)
                    sw_ms = (time.perf_counter() - tsw0) * 1000.0
                    state["current_interval_ms"] = new_ms
                    state["switch_count"] += 1
                    state["last_switch_overhead_ms"] = round(sw_ms, 2)
                    state["total_switch_overhead_ms"] = round(
                        state["total_switch_overhead_ms"] + sw_ms, 2
                    )
                    print(
                        f"SPARK_SWITCH seq={state['cmd_seq']} -> {new_ms}ms "
                        f"(overhead={sw_ms:.1f}ms)",
                        flush=True,
                    )
            time.sleep(0.25)
    finally:
        refresh_offset(query)
        try:
            query.stop()
        except Exception:
            pass
        publish_status(ready=False, stopped=True)
        spark.stop()
        print(
            f"SPARK_STOPPED {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} | "
            f"total_rows={state['total_rows']:,} | switches={state['switch_count']}",
            flush=True,
        )


if __name__ == "__main__":
    main()