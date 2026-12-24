from __future__ import annotations
import argparse
import csv
import json
import os
import shutil
import subprocess
import sys
import time
import uuid
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from baselines import build_policy
from telemetry import StreamTelemetry


def atomic_write_json(path: str, payload: dict, retries: int = 20, base_delay: float = 0.01) -> None:
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    tmp = f"{path}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    data = json.dumps(payload, indent=2)

    try:
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())

        for attempt in range(retries):
            try:
                os.replace(tmp, path)
                return
            except PermissionError as exc:
                winerr = getattr(exc, "winerror", None)
                if winerr not in (5, 32, 33) or attempt == retries - 1:
                    raise
                delay = min(base_delay * (1.5 ** attempt), 0.1)
                time.sleep(delay)
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass

# [DIGANTI - baris asli 24-31] Retry singkat jika baca bentrok dengan os.replace()
def read_json(path: str, retries: int = 5, delay: float = 0.03) -> dict | None:
    for attempt in range(retries):
        try:
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
        except FileNotFoundError:
            return None
        except (PermissionError, OSError, json.JSONDecodeError):
            if attempt < retries - 1:
                time.sleep(delay)
    return None


def main() -> None:
    parser = argparse.ArgumentParser(description="Koordinator Eksperimen Tahap 4 (Host <-> amb-spark)")
    parser.add_argument("--policy", choices=["static", "rule_based", "pid"], required=True)
    parser.add_argument("--fixed-ms", type=int, default=1000, help="Dipakai bila --policy static")
    parser.add_argument("--initial-ms", type=int, default=1000)
    parser.add_argument("--l-max-ms", type=float, default=2500.0)
    parser.add_argument("--duration", type=int, default=180, help="Durasi pengukuran aktif (detik)")
    parser.add_argument("--sample-interval", type=float, default=1.0, help="Interval log telemetri (detik)")
    parser.add_argument("--decision-interval", type=float, default=5.0, help="Interval evaluasi kontrol (detik)")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--spark-bootstrap", default="kafka:19092")
    parser.add_argument("--topic", default="sensor-events")
    parser.add_argument("--label", required=True)
    parser.add_argument("--out-dir", default="logs")
    parser.add_argument("--spark-pkg", default="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10")
    args = parser.parse_args()

    ipc_dir = os.path.join(args.out_dir, "ipc")
    if os.path.exists(ipc_dir):
        shutil.rmtree(ipc_dir)
    os.makedirs(ipc_dir, exist_ok=True)
    cmd_path = os.path.join(ipc_dir, "command.json")
    status_path = os.path.join(ipc_dir, "spark_status.json")

    init_ms = args.fixed_ms if args.policy == "static" else args.initial_ms
    policy = build_policy(args.policy, fixed_ms=args.fixed_ms, l_max_ms=args.l_max_ms)
    ckpt_dir = f"/tmp/amb_ckpt_{args.label}"

    # Bersihkan checkpoint lama agar setiap run mulai bersih dari startingOffsets='latest'
    subprocess.run(["docker", "exec", "amb-spark", "rm", "-rf", ckpt_dir], check=True)

    spark_cmd = [
        "docker", "exec", "amb-spark",
        "env", "HOME=/home/spark",
        "/opt/spark/bin/spark-submit",
        "--packages", args.spark_pkg,
        "--conf", "spark.jars.ivy=/home/spark/.ivy2",
        "/app/controller/spark_runner.py",
        "--bootstrap-servers", args.spark_bootstrap,
        "--topic", args.topic,
        "--initial-interval-ms", str(init_ms),
        "--l-max-ms", str(args.l_max_ms),
        "--ipc-dir", "/app/logs/ipc",
        "--checkpoint-dir", ckpt_dir,
        "--max-runtime-s", str(args.duration + 90),
    ]

    print(f"Menjalankan amb-spark ({policy.name}, label={args.label})...", flush=True)
    spark_log_path = os.path.join(args.out_dir, f"spark_console_{args.label}.log")
    spark_log_f = open(spark_log_path, "w", encoding="utf-8")
    spark_proc = subprocess.Popen(spark_cmd, stdout=spark_log_f, stderr=subprocess.STDOUT)

    ready_deadline = time.perf_counter() + 90.0
    st = None
    while time.perf_counter() < ready_deadline:
        if spark_proc.poll() is not None:
            spark_log_f.close()
            raise RuntimeError(f"spark_runner gagal start. Cek log: {spark_log_path}")
        st = read_json(status_path)
        if st and st.get("ready"):
            break
        time.sleep(0.5)
    if not (st and st.get("ready")):
        spark_proc.terminate()
        spark_log_f.close()
        raise TimeoutError(f"Spark tidak kunjung ready dalam 90s. Cek log: {spark_log_path}")

    tel = StreamTelemetry(args.bootstrap_servers, args.topic)
    base_offset = max(tel.prev_end_offset, int(st.get("processed_offset", 0)))
    seq = 0
    current_action_ms = init_ms
    rows = []

    print(
        f"RUN_START {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} | "
        f"policy={policy.name} | l_max={args.l_max_ms:.0f}ms | init={init_ms}ms | base_offset={base_offset:,}",
        flush=True,
    )
    print(">>> Segera jalankan generator\\producer.py di terminal lain sekarang. <<<", flush=True)

    try:
        t0 = time.perf_counter()
        next_sample = t0 + args.sample_interval
        next_decision = t0 + args.decision_interval

        # [DITAMBAHKAN - setelah baris asli 117] Inisialisasi watchdog Spark
        last_status_ts = t0
        last_status_sig = None
        last_batch_id = st.get("batch_id", -1)
        last_valid_status = st

        while (time.perf_counter() - t0) < args.duration:
            sleep_s = next_sample - time.perf_counter()
            if sleep_s > 0:
                time.sleep(sleep_s)
            next_sample += args.sample_interval

            # [DIGANTI - baris asli 125] Baca status dengan fallback ke status valid terakhir & cek Spark berhenti
            now_ts = time.perf_counter()
            if spark_proc.poll() is not None:
                raise RuntimeError(
                    f"Proses spark_runner berhenti di tengah eksperimen "
                    f"(exit_code={spark_proc.returncode}, batch terakhir={last_batch_id})"
                )

            raw_status = read_json(status_path)
            if raw_status is not None:
                if raw_status.get("stopped"):
                    raise RuntimeError(
                        f"Spark berhenti di tengah eksperimen "
                        f"(batch={raw_status.get('batch_id')}, rows={raw_status.get('total_rows')})"
                    )
                last_valid_status = raw_status
                try:
                    status_mtime = os.path.getmtime(status_path)
                except OSError:
                    status_mtime = None
                cur_sig = (
                    raw_status.get("batch_id"),
                    raw_status.get("total_rows"),
                    raw_status.get("processed_offset"),
                    raw_status.get("ts"),
                    raw_status.get("timestamp"),
                    raw_status.get("updated_at"),
                    status_mtime,
                )
                if cur_sig != last_status_sig:
                    last_status_sig = cur_sig
                    last_batch_id = raw_status.get("batch_id", last_batch_id)
                    last_status_ts = now_ts

            st = last_valid_status or {}
            spark_off = int(st.get("processed_offset", 0))
            eff_processed = spark_off if spark_off > 0 else base_offset
            mean_lat = float(st.get("last_mean_latency_ms", 0.0))
            p95_lat = float(st.get("last_p95_latency_ms", 0.0))

            snap = tel.sample_state(committed_offset=eff_processed, last_latency_ms=p95_lat)

            # [DITAMBAHKAN - setelah baris asli 131] Deteksi heartbeat stale > 10s hanya saat trafik aktif
            traffic_active = (snap["arrival_rate_rps"] > 0) or (snap["queue_lag"] > 0)
            if not traffic_active:
                last_status_ts = now_ts
            elif (now_ts - last_status_ts) > 10.0:
                raise RuntimeError(f"Spark heartbeat stale > 10s (batch terakhir={last_batch_id})")

            decision_due = time.perf_counter() >= next_decision
            if decision_due:
                next_decision += args.decision_interval
                new_action_ms = policy.select_interval({
                    "arrival_rate_rps": snap["arrival_rate_rps"],
                    "queue_lag": snap["queue_lag"],
                    "cpu_util_pct": snap["cpu_util_pct"],
                    "last_latency_ms": mean_lat,
                    "p95_latency_ms": p95_lat,
                })
                if new_action_ms != current_action_ms:
                    seq += 1
                    atomic_write_json(cmd_path, {
                        "seq": seq,
                        "interval_ms": int(new_action_ms),
                        "stop": False,
                    })
                    current_action_ms = int(new_action_ms)

            row = {
                **snap,
                "policy": policy.name,
                "action_interval_ms": current_action_ms,
                "spark_interval_ms": st.get("current_interval_ms", init_ms),
                "spark_batch_id": st.get("batch_id", -1),
                "spark_processed_offset": spark_off,
                "spark_total_rows": st.get("total_rows", 0),
                "spark_batch_rows": st.get("last_num_rows", 0),
                "spark_mean_lat_ms": mean_lat,
                "spark_p95_lat_ms": p95_lat,
                "spark_sla_violated": st.get("last_sla_violated", 0),
                "spark_total_sla_violated": st.get("total_sla_violated", 0),
                "spark_batch_dur_ms": st.get("last_batch_duration_ms", 0.0),
                "spark_switch_count": st.get("switch_count", 0),
                "spark_switch_overhead_ms": st.get("total_switch_overhead_ms", 0.0),
                "decision_tick": int(decision_due),
            }
            rows.append(row)

            if len(rows) % 5 == 0:
                print(
                    f"  [{row['wall_time']}] rate={row['arrival_rate_rps']:7.1f} rps | "
                    f"lag={row['queue_lag']:6,} | p95={p95_lat:6.0f}ms | "
                    f"cpu={row['cpu_util_pct']:4.1f}% | act={current_action_ms:4d}ms | "
                    f"rows={row['spark_total_rows']:,}",
                    flush=True,
                )
    finally:
        seq += 1
        atomic_write_json(cmd_path, {"seq": seq, "interval_ms": current_action_ms, "stop": True})
        try:
            spark_proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            spark_proc.kill()
        spark_log_f.close()
        tel.close()

    csv_path = os.path.join(args.out_dir, f"exp_{args.label}.csv")
    if rows:
        with open(csv_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
            writer.writeheader()
            writer.writerows(rows)

    last_st = read_json(status_path) or {}
    print(
        f"RUN_END {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} | "
        f"total_rows={last_st.get('total_rows', 0):,} | "
        f"total_sla_viol={last_st.get('total_sla_violated', 0):,} | "
        f"switches={last_st.get('switch_count', 0)} | csv={csv_path}",
        flush=True,
    )


if __name__ == "__main__":
    main()