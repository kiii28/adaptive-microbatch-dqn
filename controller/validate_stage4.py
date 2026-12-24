from __future__ import annotations
import argparse
import ast
import json
import os
import py_compile
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "controller"))


class Report:
    def __init__(self) -> None:
        self.counts = {"PASS": 0, "WARN": 0, "FAIL": 0}

    def add(self, status: str, name: str, detail: str = "") -> None:
        self.counts[status] += 1
        suffix = f" -> {detail}" if detail else ""
        print(f"[{status:4s}] {name}{suffix}")

    def ok(self, name: str, detail: str = "") -> None:
        self.add("PASS", name, detail)

    def warn(self, name: str, detail: str = "") -> None:
        self.add("WARN", name, detail)

    def fail(self, name: str, detail: str = "") -> None:
        self.add("FAIL", name, detail)


def run_cmd(cmd: list[str], timeout: float = 30.0) -> tuple[int, str, str]:
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return res.returncode, res.stdout.strip(), res.stderr.strip()
    except FileNotFoundError as exc:
        return 127, "", str(exc)
    except subprocess.TimeoutExpired:
        return 124, "", f"timeout > {timeout}s"


def check_files_and_imports(rep: Report) -> None:
    required = [
        "docker/docker-compose.yml",
        "generator/producer.py",
        "controller/telemetry.py",
        "controller/baselines.py",
        "controller/spark_runner.py",
        "controller/run_experiment.py",
    ]
    for rel in required:
        p = ROOT / rel
        if p.exists():
            rep.ok(f"File {rel}", f"{p.stat().st_size:,} bytes")
        else:
            rep.fail(f"File {rel}", "tidak ditemukan")

    for mod in ("numpy", "psutil", "confluent_kafka", "pandas"):
        try:
            __import__(mod)
            rep.ok(f"Python import {mod}")
        except Exception as exc:
            lvl = rep.warn if mod == "pandas" else rep.fail
            lvl(f"Python import {mod}", repr(exc))

    for name in ("telemetry.py", "baselines.py", "spark_runner.py", "run_experiment.py"):
        p = ROOT / "controller" / name
        if not p.exists():
            continue
        try:
            py_compile.compile(str(p), doraise=True)
            rep.ok(f"Syntax compile {name}")
        except py_compile.PyCompileError as exc:
            rep.fail(f"Syntax compile {name}", str(exc))


def check_baselines_logic(rep: Report) -> None:
    try:
        from baselines import ACTION_SPACE_MS, build_policy, quantize_interval
    except Exception as exc:
        rep.fail("Import baselines.py", repr(exc))
        return

    assert quantize_interval(260) == 250
    assert quantize_interval(740) == 500
    assert quantize_interval(760) == 1000
    assert quantize_interval(9000) == 5000
    rep.ok("baselines.quantize_interval", f"actions={ACTION_SPACE_MS}")

    sp = build_policy("static", fixed_ms=1000)
    outs = [sp.select_interval({"arrival_rate_rps": r, "queue_lag": r, "p95_latency_ms": 3000}) for r in (0, 500, 6000)]
    if outs == [1000, 1000, 1000]:
        rep.ok("StaticPolicy determinism", str(outs))
    else:
        rep.fail("StaticPolicy determinism", f"hasil={outs}")

    try:
        build_policy("static", fixed_ms=777)
        rep.fail("StaticPolicy invalid guard", "seharusnya menolak 777 ms")
    except ValueError:
        rep.ok("StaticPolicy invalid guard")

    rates = [500] * 8 + [2500] * 8 + [6000] * 8 + [500] * 8
    for pname in ("rule_based", "pid"):
        pol = build_policy(pname, l_max_ms=2500.0)
        act = 1000
        switches = 0
        acts, p95s = [], []
        for r in rates:
            proc_ms = 40.0 + (r * (act / 1000.0)) * 0.06
            p95 = 0.92 * act + proc_ms
            lag = max(0.0, r * (proc_ms / 1000.0) * 0.25)
            acts.append(act)
            p95s.append(p95)
            nxt = pol.select_interval({"arrival_rate_rps": r, "queue_lag": lag, "p95_latency_ms": p95})
            assert nxt in ACTION_SPACE_MS, f"{pname} menghasilkan aksi ilegal {nxt}"
            if nxt != act:
                switches += 1
            act = nxt

        # Uji penurunan darurat saat SLA terlampaui jauh
        pol.reset()
        pol.select_interval({"arrival_rate_rps": 500, "queue_lag": 0, "p95_latency_ms": 500})
        panic = pol.select_interval({"arrival_rate_rps": 6000, "queue_lag": 5000, "p95_latency_ms": 4000})
        if panic <= 500:
            rep.ok(f"{pname} SLA breach drop", f"panic_action={panic}ms")
        else:
            rep.fail(f"{pname} SLA breach drop", f"terlalu lambat: {panic}ms")

        # Uji bebas flapping saat beban konstan
        pol.reset()
        st_outs = [pol.select_interval({"arrival_rate_rps": 500, "queue_lag": 50, "p95_latency_ms": 1500}) for _ in range(15)]
        st_chg = sum(1 for i in range(1, len(st_outs)) if st_outs[i] != st_outs[i - 1])
        if st_chg <= 3:
            rep.ok(f"{pname} steady-state stability", f"changes={st_chg}, closed_loop_sw={switches}, unique={sorted(set(acts))}")
        else:
            rep.warn(f"{pname} steady-state stability", f"changes={st_chg}, closed_loop_sw={switches}")

        pol.reset()
        after_reset = pol.select_interval({"arrival_rate_rps": 2000, "queue_lag": 100, "p95_latency_ms": 1500})
        if after_reset in ACTION_SPACE_MS:
            rep.ok(f"{pname} reset()", f"first_after_reset={after_reset}ms")


def check_spark_helpers_offline(rep: Report) -> None:
    p = ROOT / "controller" / "spark_runner.py"
    if not p.exists():
        return
    tree = ast.parse(p.read_text(encoding="utf-8"))
    wanted = {"atomic_write_json", "read_command", "parse_end_offset_sum"}
    fn_nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in wanted]
    if len(fn_nodes) != len(wanted):
        rep.fail("spark_runner helper extraction", f"ditemukan {len(fn_nodes)}/{len(wanted)}")
        return
    import errno, time
    ns = {"json": json, "os": os, "time": time, "errno": errno}
    exec(compile(ast.Module(body=fn_nodes, type_ignores=[]), "spark_runner_helpers", "exec"), ns)
    
    parse_fn = ns["parse_end_offset_sum"]
    res = (
        parse_fn({"sources": [{"endOffset": json.dumps({"sensor-events": {"0": 120, "1": 130, "2": 150}})}]}, "sensor-events"),
        parse_fn({"sources": [{"endOffset": {"sensor-events": {"0": 10, "1": 20}}}]}, "sensor-events"),
        parse_fn(None, "sensor-events"),
        parse_fn({"sources": [{"endOffset": "{broken"}]}, "sensor-events"),
        parse_fn({"sources": [{"endOffset": json.dumps({"other": {"0": 5}})}]}, "sensor-events"),
    )
    if res == (400, 30, None, None, 0):
        rep.ok("spark_runner.parse_end_offset_sum", "string/dict/None/malformed/missing OK")
    else:
        rep.fail("spark_runner.parse_end_offset_sum", str(res))

    with tempfile.TemporaryDirectory() as td:
        cmd_p = os.path.join(td, "cmd.json")
        ns["atomic_write_json"](cmd_p, {"seq": 1, "interval_ms": 500, "stop": False})
        got = ns["read_command"](cmd_p)
        if got == {"seq": 1, "interval_ms": 500, "stop": False}:
            rep.ok("spark_runner IPC atomic write/read")
        else:
            rep.fail("spark_runner IPC atomic write/read", str(got))


def check_telemetry_offline(rep: Report) -> None:
    try:
        from telemetry import compute_batch_latency_stats
        res = compute_batch_latency_stats([1000, 1500, 2000, 3000], done_timestamp_ms=4000, l_max_ms=2500.0)
        if res["count"] == 4 and res["sla_violated"] == 1 and abs(res["mean_ms"] - 2125.0) < 1e-6:
            rep.ok("telemetry.compute_batch_latency_stats", str(res))
        else:
            rep.fail("telemetry.compute_batch_latency_stats", str(res))
    except Exception as exc:
        rep.fail("telemetry.compute_batch_latency_stats", repr(exc))

    tp = ROOT / "controller" / "telemetry.py"
    if tp.exists() and "self.consumer._conf" in tp.read_text(encoding="utf-8"):
        rep.warn(
            "telemetry.get_group_committed_offset",
            "memakai self.consumer._conf (tidak ada di confluent_kafka -> fallback localhost:9092); aman di run_experiment.py karena lag diambil dari spark_status.json",
        )


def check_docker_and_infra(rep: Report, bootstrap: str, topic: str, spark_pkg: str) -> None:
    rc, out, err = run_cmd(["docker", "ps", "--format", "{{.Names}}"])
    if rc != 0:
        rep.fail("Docker daemon", err or out)
        return
    names = set(out.splitlines())
    for c in ("amb-kafka", "amb-spark"):
        if c in names:
            rep.ok(f"Container {c} running")
        else:
            rep.fail(f"Container {c} running", f"aktif={sorted(names)}")

    rc, out, _ = run_cmd([
        "docker", "exec", "amb-spark", "sh", "-c",
        "touch /home/spark/.ivy2/.perm_test && rm /home/spark/.ivy2/.perm_test && echo OK",
    ])
    if rc == 0 and "OK" in out:
        rep.ok("amb-spark /home/spark/.ivy2 writable")
    else:
        rep.fail("amb-spark /home/spark/.ivy2 writable", "jalankan: docker exec -u 0 amb-spark chown -R spark:spark /home/spark/.ivy2")

    parts = spark_pkg.split(":")
    jar_pat = f"{parts[1]}-{parts[2]}"
    rc, out, _ = run_cmd(["docker", "exec", "amb-spark", "find", "/home/spark/.ivy2", "-name", f"*{jar_pat}*.jar"])
    if rc == 0 and out.strip():
        rep.ok("JAR spark-sql-kafka cached", out.splitlines()[0])
    else:
        rep.warn("JAR spark-sql-kafka cached", f"{jar_pat}.jar belum di cache Ivy (unduh lewat warm-up spark-submit --version)")

    rc, out, err = run_cmd([
        "docker", "exec", "amb-spark", "python3", "-c",
        "import socket; s=socket.create_connection(('kafka',19092), timeout=3); s.close(); print('TCP_OK')",
    ])
    if rc == 0 and "TCP_OK" in out:
        rep.ok("TCP amb-spark -> kafka:19092")
    else:
        rep.fail("TCP amb-spark -> kafka:19092", err or out)

    try:
        from telemetry import StreamTelemetry
        tel = StreamTelemetry(bootstrap, topic)
        end_off = tel.get_total_end_offset()
        t_parts = [tp.partition for tp in tel.partitions]
        tel.close()
        rep.ok(f"Kafka topic '{topic}' reachable", f"partisi={t_parts}, end_offset={end_off:,}")
    except Exception as exc:
        rep.fail(f"Kafka topic '{topic}' reachable", repr(exc))

    # Clock skew kritis: producer di Host Windows vs done_ms di container amb-spark (WSL2 VM)
    def sample_skew_ms(container: str, cmd: list[str]) -> float | None:
        t0 = time.time() * 1000.0
        rc_c, out_c, _ = run_cmd(["docker", "exec", container, *cmd], timeout=10)
        t1 = time.time() * 1000.0
        val = out_c.strip()
        if rc_c != 0 or not val.isdigit():
            return None
        return int(val) - 0.5 * (t0 + t1)

    skew_spark = sample_skew_ms("amb-spark", ["python3", "-c", "import time; print(time.time_ns()//1_000_000)"])
    if skew_spark is None:
        rep.warn("Clock skew host <-> amb-spark", "gagal membaca epoch ms")
    elif abs(skew_spark) <= 150.0:
        rep.ok("Clock skew host <-> amb-spark", f"{skew_spark:+.1f} ms (aman)")
    elif abs(skew_spark) <= 500.0:
        rep.warn("Clock skew host <-> amb-spark", f"{skew_spark:+.1f} ms (mulai menggeser latensi)")
    else:
        rep.fail("Clock skew host <-> amb-spark", f"{skew_spark:+.1f} ms (sinkronkan jam WSL2: wsl -d docker-desktop hwclock -s)")

    # amb-kafka image berbasis Alpine/BusyBox kadang tidak mendukung %3N; fallback detik
    skew_kafka = sample_skew_ms("amb-kafka", ["sh", "-c", "date +%s%3N"])
    if skew_kafka is not None:
        lvl = rep.ok if abs(skew_kafka) <= 150.0 else (rep.warn if abs(skew_kafka) <= 500.0 else rep.fail)
        lvl("Clock skew host <-> amb-kafka", f"{skew_kafka:+.1f} ms")
    else:
        rc_k, out_k, _ = run_cmd(["docker", "exec", "amb-kafka", "sh", "-c", "date +%s"], timeout=10)
        if rc_k == 0 and out_k.strip().isdigit():
            diff_s = int(out_k.strip()) - time.time()
            lvl = rep.ok if abs(diff_s) <= 1.5 else rep.warn
            lvl("Clock skew host <-> amb-kafka (resolusi detik)", f"{diff_s:+.2f} s")
        else:
            rep.warn("Clock skew host <-> amb-kafka", "gagal membaca epoch")

    # Stress test IPC bind-mount atomik host -> amb-spark (10 siklus)
    ipc_test_dir = ROOT / "logs" / "_ipc_selftest"
    ipc_test_dir.mkdir(parents=True, exist_ok=True)
    test_file = ipc_test_dir / "ping.json"
    failures = 0
    try:
        for i in range(1, 11):
            tmp = ipc_test_dir / "ping.json.tmp"
            tmp.write_text(json.dumps({"seq": i}), encoding="utf-8")
            os.replace(tmp, test_file)
            rc_i, out_i, _ = run_cmd([
                "docker", "exec", "amb-spark", "python3", "-c",
                "import json; print(json.load(open('/app/logs/_ipc_selftest/ping.json'))['seq'])",
            ], timeout=5)
            if rc_i != 0 or out_i.strip() != str(i):
                failures += 1
        if failures == 0:
            rep.ok("Bind-mount IPC atomic host -> amb-spark", "10/10 sinkron")
        else:
            rep.fail("Bind-mount IPC atomic host -> amb-spark", f"{failures}/10 gagal")
    finally:
        shutil.rmtree(ipc_test_dir, ignore_errors=True)

    rc, out, _ = run_cmd(["docker", "exec", "amb-spark", "sh", "-c", "pgrep -af spark-submit || true"])
    if out.strip():
        rep.warn("Proses spark-submit sisa", out.splitlines()[0])
    else:
        rep.ok("Tidak ada proses spark-submit sisa")

    prod = ROOT / "generator" / "producer.py"
    if prod.exists():
        rc, out, err = run_cmd([sys.executable, str(prod), "--help"], timeout=10)
        if rc == 0 and out:
            rep.ok("generator/producer.py --help", " | ".join(l.strip() for l in out.splitlines()[:6])[:160])
        else:
            rep.warn("generator/producer.py --help", (err or out)[:160])


def main() -> None:
    parser = argparse.ArgumentParser(description="Validasi Lengkap Pra-Eksperimen Tahap 4")
    parser.add_argument("--offline", action="store_true", help="Uji lokal saja tanpa Docker/Kafka")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="sensor-events")
    parser.add_argument("--spark-pkg", default="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10")
    args = parser.parse_args()

    rep = Report()
    print("=== TAHAP A: FILE, IMPORT & SYNTAX ===")
    check_files_and_imports(rep)
    print("\n=== TAHAP B: UNIT TEST BASELINES, HELPER & TELEMETRY ===")
    check_baselines_logic(rep)
    check_spark_helpers_offline(rep)
    check_telemetry_offline(rep)

    if not args.offline:
        print("\n=== TAHAP C: DOCKER, KAFKA, CLOCK SKEW & IPC ===")
        check_docker_and_infra(rep, args.bootstrap_servers, args.topic, args.spark_pkg)

    print(f"\nRINGKASAN: PASS={rep.counts['PASS']} | WARN={rep.counts['WARN']} | FAIL={rep.counts['FAIL']}")
    sys.exit(1 if rep.counts["FAIL"] > 0 else 0)


if __name__ == "__main__":
    main()