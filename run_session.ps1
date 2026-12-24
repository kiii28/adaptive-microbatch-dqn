# run_session.ps1 - Runner baseline fixed (Docker amb-spark + auto producer.py)
param(
    [ValidateSet(1, 2, 3)]
    [int]$Session = 1,          # Dipakai untuk mode main (1, 2, atau 3)
    [switch]$IncludeSmoke,      # Tambah smoke_500ms di awal sesi main
    [switch]$SmokeAll,          # Smoke test 4 baseline (~20 mnt) atau 5 dengan -Include2000 (~25 mnt)
    [switch]$Include2000,       # Ikutkan 2000ms (seluruh 5 aksi baselines.py)
    [int]$CooldownS = 0,        # 0 = otomatis (60 dtk SmokeAll, 90 dtk main)
    [int]$DrainTailS = 15,      # Buffer ekstra setelah producer selesai untuk kuras lag
    [int]$WarmupTrimMainS = 180,# Trim awal Fase 1 saat analisis mode main (0 utk smoke)
    [double]$LMaxMs = 2500.0    # Sesuai default --l-max-ms di run_experiment.py
)

$ErrorActionPreference = "Stop"

if ($SmokeAll -and $IncludeSmoke) {
    throw "Pilih salah satu saja: -SmokeAll atau -IncludeSmoke."
}
if ($CooldownS -le 0) {
    $CooldownS = if ($SmokeAll) { 60 } else { 90 }
}

$VenvPython = Join-Path $PSScriptRoot ".venv\Scripts\python.exe"
$PythonExe  = if (Test-Path $VenvPython) { $VenvPython } else { "python" }
$RunnerPy   = Join-Path $PSScriptRoot "controller\run_experiment.py"
$ProducerPy = Join-Path $PSScriptRoot "generator\producer.py"

foreach ($p in @($RunnerPy, $ProducerPy)) {
    if (-not (Test-Path $p)) { throw "Skrip tidak ditemukan: $p" }
}

$LogDir = "logs"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
$ManifestPath = Join-Path $LogDir "run_manifest.csv"

if (-not (Test-Path $ManifestPath)) {
    "run_id,session,rep,trigger_ms,l_max_ms,phase_s,duration_s,warmup_trim_s,t0_utc,t_end_utc,mode,producer_mode,producer_exit" | Out-File -FilePath $ManifestPath -Encoding utf8
}

$Queue = @()
if ($SmokeAll) {
    $Intervals = if ($Include2000) { @(500, 1000, 2000, 5000, 250) } else { @(500, 1000, 5000, 250) }
    foreach ($iv in $Intervals) {
        $Queue += @{
            RunId = "smoke_${iv}ms"; SessionId = 0; RepId = 0; TriggerMs = $iv
            PhaseS = 60; WarmupTrimS = 0; Seed = 909; ProdMode = "smoke"; Mode = "smoke"
        }
    }
} else {
    if ($Include2000) {
        $Schedule = switch ($Session) {
            1 { @{ Seed = 101; Intervals = @(500, 1000, 2000, 5000, 250) } }
            2 { @{ Seed = 202; Intervals = @(1000, 2000, 5000, 250, 500) } }
            3 { @{ Seed = 303; Intervals = @(5000, 250, 500, 1000, 2000) } }
        }
    } else {
        $Schedule = switch ($Session) {
            1 { @{ Seed = 101; Intervals = @(500, 1000, 5000, 250) } }
            2 { @{ Seed = 202; Intervals = @(1000, 5000, 250, 500) } }
            3 { @{ Seed = 303; Intervals = @(5000, 250, 500, 1000) } }
        }
    }

    if ($IncludeSmoke) {
        $Queue += @{
            RunId = "smoke_500ms"; SessionId = $Session; RepId = 0; TriggerMs = 500
            PhaseS = 60; WarmupTrimS = 0; Seed = $Schedule.Seed; ProdMode = "smoke"; Mode = "smoke"
        }
    }

    foreach ($iv in $Schedule.Intervals) {
        $Queue += @{
            RunId = "fixed_${iv}ms_rep${Session}"; SessionId = $Session; RepId = $Session; TriggerMs = $iv
            PhaseS = 600; WarmupTrimS = $WarmupTrimMainS; Seed = $Schedule.Seed; ProdMode = "full"; Mode = "main"
        }
    }
}

function Invoke-BaselineRun {
    param([hashtable]$Cfg)

    $ActiveS   = 3 * $Cfg.PhaseS
    $DurationS = $ActiveS + $DrainTailS   # smoke: 195 dtk | full: 1815 dtk
    $HwHint    = Join-Path $LogDir "$($Cfg.RunId)_hwinfo.csv"
    $ProdOut   = Join-Path $LogDir "producer_stdout_$($Cfg.RunId).log"
    $ProdErr   = Join-Path $LogDir "producer_stderr_$($Cfg.RunId).log"

    Write-Host "`n=== SIAP: $($Cfg.RunId) | mode=$($Cfg.Mode) | fixed=$($Cfg.TriggerMs)ms | l_max=${LMaxMs}ms | prod=$($Cfg.ProdMode) (${ActiveS}s) + tail ${DrainTailS}s | seed=$($Cfg.Seed) ===" -ForegroundColor Cyan
    Write-Host "1) Jangan jalankan producer.py manual (otomatis start saat RUN_START)."
    Write-Host "2) Mulai HWiNFO64 CSV logging -> $HwHint"
    Read-Host "Tekan Enter saat HWiNFO64 sudah mulai merekam..."

    $RunnerArgs = @(
        "-u", $RunnerPy,
        "--policy", "static",
        "--fixed-ms", "$($Cfg.TriggerMs)",
        "--initial-ms", "$($Cfg.TriggerMs)",
        "--l-max-ms", "$LMaxMs",
        "--duration", "$DurationS",
        "--sample-interval", "1.0",
        "--label", "$($Cfg.RunId)",
        "--out-dir", "$LogDir"
    )

    $ProdArgs = @(
        "-u", "`"$ProducerPy`"",
        "--mode", "$($Cfg.ProdMode)",
        "--seed", "$($Cfg.Seed)",
        "--label", "prod_$($Cfg.RunId)",
        "--out-dir", "$LogDir"
    )

    $t0Utc       = ""
    $prodStarted = $false
    $prodProc    = $null
    $runnerExit  = -1
    $prodExit    = -1
    $prevEap     = $ErrorActionPreference

    try {
        $ErrorActionPreference = "Continue"
        & $PythonExe @RunnerArgs | ForEach-Object {
            $line = "$_"
            Write-Host $line
            if ((-not $prodStarted) -and ($line -match '^RUN_START ')) {
                $t0Utc = [DateTime]::UtcNow.ToString("yyyy-MM-ddTHH:mm:ss.fffZ")
                $prodStarted = $true
                Write-Host ">>> [AUTO] Meluncurkan producer.py (mode=$($Cfg.ProdMode), seed=$($Cfg.Seed)) pada $t0Utc ..." -ForegroundColor Magenta
                $prodProc = Start-Process -FilePath $PythonExe `
                    -ArgumentList $ProdArgs `
                    -NoNewWindow `
                    -RedirectStandardOutput $ProdOut `
                    -RedirectStandardError $ProdErr `
                    -PassThru
            }
        }
        $runnerExit = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $prevEap
        if ($null -ne $prodProc) {
            if (-not $prodProc.HasExited) {
                if ($runnerExit -eq 0) {
                    $null = $prodProc.WaitForExit(30000)
                }
                if (-not $prodProc.HasExited) {
                    Stop-Process -Id $prodProc.Id -Force -ErrorAction SilentlyContinue
                }
            }
            $prodExit = if ($prodProc.HasExited) { $prodProc.ExitCode } else { -999 }
        }
    }

    if ($runnerExit -ne 0 -or (-not $prodStarted)) {
        Write-Host "GAGAL: runnerExit=$runnerExit | prodStarted=$prodStarted | prodExit=$prodExit. Tidak dicatat ke manifest." -ForegroundColor Red
        throw "Eksekusi $($Cfg.RunId) gagal. Cek log di $LogDir dan hentikan HWiNFO64 logging."
    }

    $tEndUtc = [DateTime]::UtcNow.ToString("yyyy-MM-ddTHH:mm:ss.fffZ")
    "$($Cfg.RunId),$($Cfg.SessionId),$($Cfg.RepId),$($Cfg.TriggerMs),$LMaxMs,$($Cfg.PhaseS),$DurationS,$($Cfg.WarmupTrimS),$t0Utc,$tEndUtc,$($Cfg.Mode),$($Cfg.ProdMode),$prodExit" | Add-Content -Path $ManifestPath -Encoding utf8

    $prodColor = if ($prodExit -eq 0) { "Yellow" } else { "Red" }
    Write-Host "Selesai (producer exit=$prodExit). Hentikan HWiNFO64 logging sekarang untuk $($Cfg.RunId)." -ForegroundColor $prodColor
}

$ModeLabel = if ($SmokeAll) { "SmokeAll ($($Queue.Count) baseline)" } else { "Sesi $Session ($($Queue.Count) baseline)" }
Write-Host "Memulai $ModeLabel | Cool-down: ${CooldownS}s | l_max: ${LMaxMs}ms | DrainTail: ${DrainTailS}s" -ForegroundColor Green

for ($i = 0; $i -lt $Queue.Count; $i++) {
    Invoke-BaselineRun -Cfg $Queue[$i]
    if ($i -lt ($Queue.Count - 1)) {
        Write-Host "Cool-down $CooldownS detik untuk stabilisasi termal CPU..." -ForegroundColor Green
        Start-Sleep -Seconds $CooldownS
    }
}

Write-Host "`n$ModeLabel selesai. Cek $ManifestPath dan jalankan: python .\parse_baseline.py" -ForegroundColor Green