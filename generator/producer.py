import argparse
import csv
import math
import os
import random
import time
from datetime import datetime
from confluent_kafka import Producer


PHASES_CONFIG = {
    "check": [(1, 5, 20)],  # 100 rekaman untuk verifikasi koneksi
    "smoke": [(1, 60, 500), (2, 60, 2500), (3, 60, 6000)],  # 540.000 rekaman
    "full": [(1, 600, 500), (2, 600, 2500), (3, 600, 6000)],  # 5.400.000 rekaman
}

NODES = tuple(f"sensor-{i:02d}" for i in range(1, 21))


def build_padding_suffixes(target_bytes: int) -> tuple[str, str]:
    """Sesuaikan panjang padding agar tiap JSON berukuran tepat target_bytes."""
    if target_bytes <= 0:
        return "", ""
    # Base length untuk evt 7 digit, timestamp 13 digit, sensor-XX, metric XX.X:
    # status "OK" = 106 byte; ,"pad":"" = 9 byte
    pad_ok = max(0, target_bytes - 106 - 9)
    pad_warn = max(0, pad_ok - 2)  # "WARN" lebih panjang 2 byte dari "OK"
    return f',"pad":"{"x" * pad_ok}"', f',"pad":"{"x" * pad_warn}"'


def main():
    parser = argparse.ArgumentParser(
        description="Generator aliran data JSON 3 fase untuk Kafka"
    )
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="sensor-events")
    parser.add_argument("--mode", choices=["check", "smoke", "full"], default="smoke")
    parser.add_argument("--payload-bytes", type=int, default=256,
                        help="Target byte/pesan (0 = JSON polos ~106 byte)")
    parser.add_argument("--jitter", type=float, default=0.0,
                        help="Amplitudo fluktuasi sinus (0.0 datar, maks 0.5)")
    parser.add_argument("--label", default="smoke_test")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out-dir", default="logs")
    args = parser.parse_args()

    if not (0.0 <= args.jitter <= 0.5):
        raise ValueError("--jitter harus berada pada rentang 0.0 hingga 0.5")

    os.makedirs(args.out_dir, exist_ok=True)
    rng = random.Random(args.seed)
    pad_ok, pad_warn = build_padding_suffixes(args.payload_bytes)
    phases = PHASES_CONFIG[args.mode]

    delivery_errors = 0

    def on_delivery(err, _msg):
        nonlocal delivery_errors
        if err is not None:
            delivery_errors += 1

    producer = Producer({
        "bootstrap.servers": args.bootstrap_servers,
        "acks": "1",
        "compression.type": "none",
        "linger.ms": 5,
        "batch.size": 65536,
        "queue.buffering.max.messages": 200000,
        "client.id": f"amb-producer-{args.label}",
    })

    omega = (2.0 * math.pi) / 20.0  # periode fluktuasi 20 detik
    seq = 0
    total_sent = 0
    summary_rows = []

    run_start_wall = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"RUN_START {run_start_wall} | mode={args.mode} | label={args.label} | jitter={args.jitter}")

    for phase_id, duration_s, base_rate in phases:
        target_total = duration_s * base_rate
        phase_sent = 0
        phase_bytes = 0
        err_before = delivery_errors
        t0 = time.perf_counter()
        last_report = t0

        while phase_sent < target_total:
            elapsed = time.perf_counter() - t0
            if elapsed > duration_s + 10.0:
                print(f"[PERINGATAN] Fase {phase_id} melebihi batas waktu +10s; menghentikan fase.")
                break

            if args.jitter == 0.0:
                expected = int(elapsed * base_rate)
            else:
                # Integral analitik: rate(t) = base_rate * (1 + jitter * sin(omega * t))
                expected = int(
                    base_rate * (elapsed + (args.jitter / omega) * (1.0 - math.cos(omega * elapsed)))
                )

            if elapsed >= duration_s:
                expected = target_total

            due = min(target_total, expected) - phase_sent
            if due <= 0:
                producer.poll(0)
                time.sleep(0.0005)
                continue

            # Kirim per potongan maks 500 pesan agar responsif terhadap waktu
            batch_limit = min(due, 500)
            ts_ms = time.time_ns() // 1_000_000

            for _ in range(batch_limit):
                seq += 1
                node = NODES[seq % 20]
                val = rng.uniform(20.0, 99.9)
                if (seq % 10) == 0:
                    status = "WARN"
                    suffix = pad_warn
                else:
                    status = "OK"
                    suffix = pad_ok

                payload = (
                    f'{{"event_id":"evt-{seq:07d}","timestamp":{ts_ms},'
                    f'"node_id":"{node}","metric_val":{val:.1f},"status":"{status}"{suffix}}}'
                ).encode("ascii")

                while True:
                    try:
                        producer.produce(
                            args.topic,
                            value=payload,
                            key=node.encode("ascii"),
                            callback=on_delivery,
                        )
                        break
                    except BufferError:
                        producer.poll(0.01)

                phase_sent += 1
                phase_bytes += len(payload)
                if (phase_sent % 200) == 0:
                    producer.poll(0)

            now = time.perf_counter()
            if now - last_report >= 10.0:
                rate_now = phase_sent / max(1e-6, now - t0)
                print(
                    f"  [Fase {phase_id}] t={now - t0:5.1f}/{duration_s}s | "
                    f"terkirim={phase_sent:,}/{target_total:,} | laju={rate_now:,.1f} rec/s | "
                    f"err={delivery_errors - err_before}"
                )
                last_report = now

        producer.flush(timeout=30.0)
        phase_elapsed = time.perf_counter() - t0
        actual_rate = phase_sent / max(1e-6, phase_elapsed)
        phase_err = delivery_errors - err_before
        avg_bytes = phase_bytes / max(1, phase_sent)
        status_audit = "PASS" if (actual_rate >= 0.95 * base_rate and phase_err == 0) else "CHECK"
        total_sent += phase_sent

        print(
            f"--> Selesai Fase {phase_id}: {phase_sent:,} pesan dalam {phase_elapsed:.2f}s "
            f"({actual_rate:,.1f} rec/s vs target {base_rate:,}) | rata-rata {avg_bytes:.1f} B | "
            f"err={phase_err} | {status_audit}"
        )

        summary_rows.append({
            "label": args.label,
            "mode": args.mode,
            "fase": phase_id,
            "durasi_target_detik": duration_s,
            "durasi_aktual_detik": round(phase_elapsed, 3),
            "laju_target_rps": base_rate,
            "laju_aktual_rps": round(actual_rate, 2),
            "target_rekaman": target_total,
            "pesan_terkirim": phase_sent,
            "pesan_gagal": phase_err,
            "rata_ukuran_byte": round(avg_bytes, 1),
            "status_audit": status_audit,
        })

    run_end_wall = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    csv_path = os.path.join(args.out_dir, f"producer_{args.label}_summary.csv")
    with open(csv_path, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(summary_rows[0].keys()))
        writer.writeheader()
        writer.writerows(summary_rows)

    print(f"RUN_END   {run_end_wall} | total_terkirim={total_sent:,} | total_err={delivery_errors}")
    print(f"Ringkasan audit tersimpan di: {csv_path}")


if __name__ == "__main__":
    main()