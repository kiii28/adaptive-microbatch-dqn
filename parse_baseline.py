import json
from pathlib import Path
import pandas as pd

LOG_DIR = Path("./logs")
SLA_MS = 500.0            # Sesuaikan ambang batas SLA latensi (ms)
LOCAL_TZ = "Asia/Jakarta" # WIB = UTC+7

def read_hwinfo_csv(path: Path) -> pd.DataFrame:
    for enc in ("cp1252", "utf-8-sig", "latin-1"):
        try:
            df = pd.read_csv(path, encoding=enc, low_memory=False)
            break
        except UnicodeDecodeError:
            continue
    # Hapus baris header ulang / summary footer HWiNFO
    df = df[df["Date"].astype(str) != "Date"].copy()
    df["ts_local"] = pd.to_datetime(
        df["Date"].astype(str).str.strip() + " " + df["Time"].astype(str).str.strip(),
        dayfirst=True,
        errors="coerce",
    )
    df = df.dropna(subset=["ts_local"]).sort_values("ts_local").reset_index(drop=True)
    df["ts_utc"] = df["ts_local"].dt.tz_localize(LOCAL_TZ, ambiguous="NaT").dt.tz_convert("UTC")
    df = df.dropna(subset=["ts_utc"]).reset_index(drop=True)

    # Cari kolom daya & suhu otomatis (Intel / AMD)
    pwr_col = next((c for c in df.columns if "CPU Package Power" in c), None)
    if pwr_col is None:
        raise ValueError(f"Kolom 'CPU Package Power' tidak ditemukan di {path}")
    temp_col = next((c for c in df.columns if "Tctl/Tdie" in c or "Core Max" in c), None)

    df["power_w"] = pd.to_numeric(df[pwr_col], errors="coerce")
    df["temp_c"] = pd.to_numeric(df[temp_col], errors="coerce") if temp_col else float("nan")
    # Hitung energi trapesium sebelum slicing fase agar batas antar-fase presisi
    dt_s = df["ts_utc"].diff().dt.total_seconds()
    df["dt_s"] = dt_s
    df["energy_j"] = 0.5 * (df["power_w"] + df["power_w"].shift(1)) * dt_s
    return df

def read_spark_jsonl(path: Path) -> pd.DataFrame:
    rows = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            r = json.loads(line)
            dur = r.get("durationMs") or {}
            rows.append({
                "batch_id": r.get("batchId"),
                "ts_utc": pd.to_datetime(r["timestamp"], utc=True),
                "num_rows": r.get("numInputRows", 0),
                "input_rps": r.get("inputRowsPerSecond", 0.0),
                "processed_rps": r.get("processedRowsPerSecond", 0.0),
                "latency_ms": dur.get("triggerExecution", r.get("batchDuration")),
            })
    return pd.DataFrame(rows)

def assign_phase(elapsed_s: float, warmup_s: int, phase_s: int) -> str:
    if elapsed_s < 0:
        return "pre"
    if elapsed_s < warmup_s:
        return "warmup"
    if elapsed_s < warmup_s + phase_s:
        return "low"
    if elapsed_s < warmup_s + 2 * phase_s:
        return "normal"
    if elapsed_s <= warmup_s + 3 * phase_s:
        return "bursty"
    return "post"

def main():
    manifest = pd.read_csv(LOG_DIR / "run_manifest.csv")
    results = []

    for _, row in manifest.iterrows():
        run_id = row["run_id"]
        hw_path = LOG_DIR / f"{run_id}_hwinfo.csv"
        sp_path = LOG_DIR / f"{run_id}_spark.jsonl"
        if not (hw_path.exists() and sp_path.exists()):
            print(f"[SKIP] File belum lengkap untuk {run_id}")
            continue

        t0_utc = pd.Timestamp(row["t0_utc"])
        w_s, p_s = int(row["warmup_s"]), int(row["phase_s"])

        df_hw = read_hwinfo_csv(hw_path)
        df_hw["elapsed_s"] = (df_hw["ts_utc"] - t0_utc).dt.total_seconds()
        df_hw["phase"] = df_hw["elapsed_s"].apply(lambda x: assign_phase(x, w_s, p_s))

        df_sp = read_spark_jsonl(sp_path)
        df_sp["elapsed_s"] = (df_sp["ts_utc"] - t0_utc).dt.total_seconds()
        df_sp["phase"] = df_sp["elapsed_s"].apply(lambda x: assign_phase(x, w_s, p_s))
        df_sp["sla_violation"] = df_sp["latency_ms"] > SLA_MS

        hw_v = df_hw[df_hw["phase"].isin(["low", "normal", "bursty"])]
        sp_v = df_sp[df_sp["phase"].isin(["low", "normal", "bursty"])]

        agg = (
            hw_v.groupby("phase").agg(
                energy_j=("energy_j", "sum"),
                avg_power_w=("power_w", "mean"),
                max_temp_c=("temp_c", "max"),
                hw_samples=("power_w", "count"),
                max_dt_s=("dt_s", "max"),
            )
            .join(
                sp_v.groupby("phase").agg(
                    batches=("batch_id", "count"),
                    total_rows=("num_rows", "sum"),
                    mean_latency_ms=("latency_ms", "mean"),
                    p95_latency_ms=("latency_ms", lambda s: s.quantile(0.95)),
                    sla_violation_rate=("sla_violation", "mean"),
                ),
                how="left",
            )
            .reset_index()
        )
        agg["joule_per_record"] = agg["energy_j"] / agg["total_rows"].replace(0, float("nan"))
        agg["run_id"] = run_id
        agg["mode"] = row["mode"]
        agg["trigger_ms"] = int(row["trigger_ms"])
        agg["rep"] = int(row["rep"])
        results.append(agg)

    if not results:
        print("Belum ada pasangan log yang siap diproses.")
        return

    out = pd.concat(results, ignore_index=True)
    out.to_csv(LOG_DIR / "baseline_summary_per_phase.csv", index=False)

    # Ringkasan mean ± std khusus run utama (tanpa smoke test)
    main_df = out[out["mode"] == "main"]
    if not main_df.empty:
        paper_tbl = main_df.groupby(["trigger_ms", "phase"])[
            ["joule_per_record", "avg_power_w", "mean_latency_ms", "p95_latency_ms", "sla_violation_rate"]
        ].agg(["mean", "std"])
        paper_tbl.to_csv(LOG_DIR / "baseline_paper_table.csv")
        print(paper_tbl.round(4))

if __name__ == "__main__":
    main()