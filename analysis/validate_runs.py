from __future__ import annotations
import argparse
import glob
import os
import re
from pathlib import Path
import pandas as pd

REQUIRED_COLS = [
    "wall_time", "timestamp_ms", "dt_s", "end_offset", "delta_msgs",
    "arrival_rate_rps", "queue_lag", "cpu_util_pct", "mem_util_pct",
    "policy", "action_interval_ms", "spark_interval_ms", "spark_batch_id",
    "spark_processed_offset", "spark_total_rows", "spark_batch_rows",
    "spark_mean_lat_ms", "spark_p95_lat_ms", "spark_sla_violated",
    "spark_total_sla_violated", "spark_switch_count", "spark_switch_overhead_ms",
]


def load_hwinfo(path: str) -> pd.DataFrame | None:
    if not path or not os.path.exists(path):
        return None
    for enc in ("utf-8-sig", "cp1252", "latin-1"):
        try:
            df = pd.read_csv(path, encoding=enc, low_memory=False)
            break
        except UnicodeDecodeError:
            continue
    else:
        return None

    if "Date" not in df.columns or "Time" not in df.columns:
        return None
    df = df[df["Date"].astype(str).str.contains(r"\d", regex=True, na=False)].copy()
    joined = df["Date"].astype(str).str.strip() + " " + df["Time"].astype(str).str.strip()
    dt = pd.to_datetime(joined, dayfirst=True, format="mixed", errors="coerce")
    if dt.isna().mean() > 0.5:
        dt = pd.to_datetime(joined, dayfirst=False, format="mixed", errors="coerce")
    df["hw_dt"] = dt
    return df.dropna(subset=["hw_dt"]).sort_values("hw_dt").reset_index(drop=True)


def find_col(df: pd.DataFrame, patterns: list[str]) -> str | None:
    for pat in patterns:
        rx = re.compile(pat, re.IGNORECASE)
        for col in df.columns:
            if rx.search(str(col)):
                return col
    return None


def audit_single(exp_path: str, l_max_ms: float, hwinfo_dir: str) -> dict:
    label = Path(exp_path).stem.removeprefix("exp_")
    df = pd.read_csv(exp_path)
    issues, warns = [], []

    missing = [c for c in REQUIRED_COLS if c not in df.columns]
    if missing:
        return {"label": label, "status": "FAIL", "issues": [f"kolom kurang: {missing}"], "warns": []}

    n = len(df)
    if n < 30:
        warns.append(f"jumlah sampel sedikit ({n} baris)")
    if df[REQUIRED_COLS].isna().any().any():
        issues.append("ditemukan nilai NaN")
    if (df["end_offset"].diff().dropna() < 0).any():
        issues.append("end_offset tidak monoton")
    if (df["spark_total_rows"].diff().dropna() < 0).any():
        issues.append("spark_total_rows turun (indikasi duplikasi/reset checkpoint)")

    dt_med = float(df["dt_s"].median())
    dt_max = float(df["dt_s"].max())
    if dt_max > 2.5:
        warns.append(f"sampling jitter tinggi (max dt_s={dt_max:.2f}s)")

    active = df[df["delta_msgs"] > 0]
    total_produced = int(df["delta_msgs"].sum())
    total_rows = int(df["spark_total_rows"].iloc[-1])
    if total_rows == 0:
        issues.append("spark_total_rows = 0 (Spark tidak mengonsumsi pesan)")
    elif total_produced > 0:
        ratio = total_rows / total_produced
        if ratio < 0.85:
            warns.append(f"rasio konsumsi rendah ({ratio:.2%}: {total_rows:,}/{total_produced:,})")

    if not active.empty:
        mid_slice = df.loc[active.index[0]:active.index[-1]]
        mid_empty = int(((mid_slice["spark_batch_rows"] == 0) & (mid_slice["spark_batch_id"] >= 0)).sum())
        if mid_empty > 0:
            warns.append(f"{mid_empty} sampel batch kosong di tengah beban aktif (rawan bias p95=0 ke controller)")

    nz = df[df["spark_batch_rows"] > 0]
    if nz.empty:
        p95_med = p95_max = mean_avg = sla_pct = 0.0
    else:
        if (nz["spark_p95_lat_ms"] < 0).any() or (nz["spark_mean_lat_ms"] < 0).any():
            issues.append("ditemukan latensi negatif")
        bad_order = int((nz["spark_p95_lat_ms"] + 1e-2 < nz["spark_mean_lat_ms"]).sum())
        if bad_order > 0:
            issues.append(f"p95 < mean pada {bad_order} sampel")
        if (nz["spark_p95_lat_ms"] < 5.0).mean() > 0.5:
            issues.append(">50% sampel p95 < 5 ms -> indikasi kuat clock skew Host vs amb-spark!")
        p95_med = float(nz["spark_p95_lat_ms"].median())
        p95_max = float(nz["spark_p95_lat_ms"].max())
        mean_avg = float(nz["spark_mean_lat_ms"].mean())
        total_viol = int(df["spark_total_sla_violated"].iloc[-1])
        sla_pct = (total_viol / max(total_rows, 1)) * 100.0

    policy_name = str(df["policy"].iloc[0])
    switches = int(df["spark_switch_count"].iloc[-1])
    sw_ovh_ms = float(df["spark_switch_overhead_ms"].iloc[-1])
    mismatch_ratio = float((df["action_interval_ms"] != df["spark_interval_ms"]).mean())
    if policy_name.startswith("static_") and switches > 0:
        issues.append(f"static policy mengalami {switches} switch")
    if mismatch_ratio > 0.25:
        warns.append(f"action != spark_interval pada {mismatch_ratio:.1%} sampel (lag/overhead switch)")

    r_max = float(df["arrival_rate_rps"].max())
    avg_rps = total_produced / max(float(df["dt_s"].sum()), 1e-6)

    log_path = os.path.join(os.path.dirname(exp_path), f"spark_console_{label}.log")
    if os.path.exists(log_path):
        txt = Path(log_path).read_text(encoding="utf-8", errors="ignore")
        if re.search(r"\b(Traceback|Exception in thread|OutOfMemoryError|ERROR)\b", txt):
            warns.append(f"ada pesan error di {os.path.basename(log_path)}")
        if "SPARK_READY" not in txt:
            warns.append("penanda SPARK_READY tidak ditemukan di log konsol")

    hw_path = next(
        (os.path.join(hwinfo_dir, f"hwinfo_{label}.{ext}") for ext in ("CSV", "csv")
         if os.path.exists(os.path.join(hwinfo_dir, f"hwinfo_{label}.{ext}"))),
        None,
    )
    avg_w = energy_j = j_per_1k = max_temp = throttled = None
    hw_matched = {}
    if hw_path:
        hw = load_hwinfo(hw_path)
        if hw is not None and not hw.empty:
            t_start = pd.to_datetime(df["wall_time"].iloc[0])
            t_end = pd.to_datetime(df["wall_time"].iloc[-1])
            seg = hw[(hw["hw_dt"] >= t_start) & (hw["hw_dt"] <= t_end)].copy()
            if len(seg) < 5:
                warns.append(f"overlap HWiNFO sedikit ({len(seg)} baris) - cek jam sistem/file {os.path.basename(hw_path)}")
            else:
                pwr_col = find_col(seg, [
                    r"CPU.*(Package Power|PPT).*\[W\]",
                    r"CPU.*Core Power.*\[W\]",
                    r"^(?!.*GPU).*Package Power.*\[W\]",
                    r"Total System Power.*\[W\]",
                ])
                temp_col = find_col(seg, [r"Tctl/Tdie.*\[", r"CPU Package.*\[°C\]", r"CPU \(Tdie\)"])
                throt_col = find_col(seg, [r"Thermal Throttling", r"PROCHOT"])
                hw_matched = {"pwr": pwr_col, "temp": temp_col, "throt": throt_col}
                if pwr_col:
                    pvals = pd.to_numeric(seg[pwr_col], errors="coerce").dropna()
                    if not pvals.empty:
                        avg_w = float(pvals.mean())
                        dur_s = max(float((seg["hw_dt"].iloc[-1] - seg["hw_dt"].iloc[0]).total_seconds()), 1.0)
                        dts = seg["hw_dt"].diff().dt.total_seconds().fillna(dur_s / len(seg)).clip(lower=0.0, upper=10.0)
                        ps = pd.to_numeric(seg[pwr_col], errors="coerce").fillna(avg_w)
                        energy_j = float((ps * dts).sum())
                        if total_rows > 0:
                            j_per_1k = energy_j / (total_rows / 1000.0)
                if temp_col:
                    tvals = pd.to_numeric(seg[temp_col], errors="coerce").dropna()
                    if not tvals.empty:
                        max_temp = float(tvals.max())
                if throt_col:
                    yes_cnt = int(seg[throt_col].astype(str).str.strip().str.lower().isin(["yes", "1", "true"]).sum())
                    throttled = yes_cnt
                    if yes_cnt > 0:
                        warns.append(f"thermal throttling terdeteksi pada {yes_cnt} sampel ({throt_col})")
        else:
            warns.append(f"gagal parsing {os.path.basename(hw_path)}")

    status = "FAIL" if issues else ("WARN" if warns else "PASS")
    return {
        "label": label, "policy": policy_name, "status": status, "samples": n,
        "dt_med": round(dt_med, 3), "avg_rps": round(avg_rps, 1), "peak_rps": round(r_max, 1),
        "produced": total_produced, "rows": total_rows, "mean_lat_ms": round(mean_avg, 1),
        "p95_med_ms": round(p95_med, 1), "p95_max_ms": round(p95_max, 1),
        "sla_viol_pct": round(sla_pct, 2), "switches": switches,
        "sw_ovh_s": round(sw_ovh_ms / 1000.0, 2),
        "avg_cpu_pct": round(float(df["cpu_util_pct"].mean()), 1),
        "avg_w": round(avg_w, 2) if avg_w is not None else None,
        "energy_j": round(energy_j, 1) if energy_j is not None else None,
        "j_per_1k": round(j_per_1k, 3) if j_per_1k is not None else None,
        "max_temp_c": round(max_temp, 1) if max_temp is not None else None,
        "throttled": throttled, "hw_matched": hw_matched,
        "issues": issues, "warns": warns,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Audit otomatis hasil eksperimen Tahap 4 + HWiNFO64")
    parser.add_argument("--glob", default="logs/exp_*.csv")
    parser.add_argument("--l-max-ms", type=float, default=2500.0)
    parser.add_argument("--hwinfo-dir", default="logs")
    parser.add_argument("--out-csv", default="logs/validation_summary.csv")
    args = parser.parse_args()

    files = sorted(glob.glob(args.glob))
    if not files:
        print(f"Tidak ada file yang cocok dengan pola: {args.glob}")
        raise SystemExit(1)

    results = [audit_single(f, args.l_max_ms, args.hwinfo_dir) for f in files]
    print("=== AUDIT PER RUN ===")
    for r in results:
        print(
            f"[{r['status']:4s}] {r['label']} ({r['policy']}) | rows={r.get('rows', 0):,}/{r.get('produced', 0):,} "
            f"| p95_med={r.get('p95_med_ms', 0)}ms | SLA_viol={r.get('sla_viol_pct', 0)}% "
            f"| sw={r.get('switches', 0)} | J/1k={r.get('j_per_1k')}"
        )
        if r.get("hw_matched"):
            print(f"   - HWiNFO cols: {r['hw_matched']}")
        for msg in r["issues"]:
            print(f"   - FAIL: {msg}")
        for msg in r["warns"]:
            print(f"   - WARN: {msg}")

    cols = [
        "label", "policy", "status", "samples", "avg_rps", "peak_rps",
        "rows", "mean_lat_ms", "p95_med_ms", "p95_max_ms", "sla_viol_pct",
        "switches", "sw_ovh_s", "avg_cpu_pct", "avg_w", "energy_j", "j_per_1k", "max_temp_c",
    ]
    sdf = pd.DataFrame([{c: r.get(c) for c in cols} for r in results])
    os.makedirs(os.path.dirname(args.out_csv) or ".", exist_ok=True)
    sdf.to_csv(args.out_csv, index=False)
    print(f"\n=== TABEL PERBANDINGAN (tersimpan di {args.out_csv}) ===")
    print(sdf.to_string(index=False))
    raise SystemExit(1 if any(r["status"] == "FAIL" for r in results) else 0)


if __name__ == "__main__":
    main()