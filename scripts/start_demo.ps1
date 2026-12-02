<#
.SYNOPSIS
    One-click Windows PowerShell launcher for the Grid Risk Engine live closed-loop demo.

.DESCRIPTION
    1. Ensures Docker MongoDB replica set (rs0) is running (`docker compose up -d`).
    2. Verifies MongoDB connectivity and runs `scripts/seed_topology.py` if topology or on-call contacts are empty.
    3. Launches all 4 control-room services in separate labeled PowerShell windows:
       - FastAPI Action Callback API (`uvicorn src.alerts.action_api:app --host 0.0.0.0 --port 8000`)
       - MongoDB Change Stream Alert Watcher (`python -m src.alerts.watcher`)
       - Real-Time Telemetry Streamer & Auto-Verifier (`python -m scripts.run_realtime`)
       - Streamlit SCADA Control Room Dashboard (`streamlit run src/ui/dashboard.py`)
    4. Prints a clear startup summary with live URLs and demo tips.

.EXAMPLE
    .\scripts\start_demo.ps1

.EXAMPLE
    .\scripts\start_demo.ps1 -DryRun -ResetToken
#>

[CmdletBinding()]
param(
    [switch]$SkipDocker,
    [switch]$ForceSeed,
    [switch]$DryRun,
    [switch]$ResetToken,
    [double]$IntervalSeconds = 5.0,
    [int]$ApiPort = 8000,
    [int]$DashboardPort = 8501
)

$ErrorActionPreference = "Stop"

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Set-Location $RepoRoot

Write-Host ""
Write-Host "=================================================================" -ForegroundColor Cyan
Write-Host "   GRID RISK ENGINE (MongoDB) - SCADA Closed-Loop Demo Launcher  " -ForegroundColor Cyan
Write-Host "=================================================================" -ForegroundColor Cyan
Write-Host "Repository : $RepoRoot" -ForegroundColor DarkGray

# 1. Resolve Python virtual environment & .env
$VenvPython = Join-Path $RepoRoot ".venv\Scripts\python.exe"
$VenvStreamlit = Join-Path $RepoRoot ".venv\Scripts\streamlit.exe"
$VenvUvicorn = Join-Path $RepoRoot ".venv\Scripts\uvicorn.exe"

if (Test-Path $VenvPython) {
    $PythonExe = $VenvPython
} else {
    Write-Warning "Virtual environment (.venv) not found; falling back to system 'python'."
    $PythonExe = "python"
}

$EnvFile = Join-Path $RepoRoot ".env"
$EnvExample = Join-Path $RepoRoot ".env.example"
if (-not (Test-Path $EnvFile) -and (Test-Path $EnvExample)) {
    Copy-Item $EnvExample $EnvFile
    Write-Host "[OK] Created .env from .env.example (edit .env to enable live ntfy/SMTP/Telegram)." -ForegroundColor Green
}

# 2. Ensure Docker MongoDB replica set (rs0) is running
if (-not $SkipDocker) {
    $DockerCmd = Get-Command docker -ErrorAction SilentlyContinue
    if ($null -ne $DockerCmd) {
        Write-Host ""
        Write-Host "[1/4] Checking Docker MongoDB replica set (docker compose up -d)..." -ForegroundColor Yellow
        & docker compose up -d
        if ($LASTEXITCODE -ne 0) {
            Write-Warning "docker compose up -d returned exit code $LASTEXITCODE; continuing to ping configured MongoDB..."
        }
    } else {
        Write-Warning "Docker CLI not found in PATH; assuming local or Atlas MongoDB is already running."
    }
} else {
    Write-Host "[1/4] Skipping Docker startup (-SkipDocker specified)." -ForegroundColor DarkYellow
}

# Wait briefly for MongoDB connectivity
Write-Host "[2/4] Verifying MongoDB connectivity..." -ForegroundColor Yellow
$MongoReady = $false
for ($attempt = 1; $attempt -le 10; $attempt++) {
    & $PythonExe -m src.db.connection --ping *> $null
    if ($LASTEXITCODE -eq 0) {
        $MongoReady = $true
        break
    }
    Write-Host "      Waiting for MongoDB ($attempt/10)..." -ForegroundColor DarkGray
    Start-Sleep -Seconds 2
}

if (-not $MongoReady) {
    Write-Error "Could not reach MongoDB. Start Docker (`docker compose up -d`) or check MONGODB_URI/MONGODB_HOST in .env."
    exit 1
}
Write-Host "[OK] MongoDB ping succeeded." -ForegroundColor Green

# 3. Seed topology & on-call contacts if needed
Write-Host "[3/4] Checking grid_topology & oncall_contacts..." -ForegroundColor Yellow
$NeedsSeed = $ForceSeed.IsPresent
if (-not $NeedsSeed) {
    $SeedCheckScript = "from src.config import GridSettings; from src.db.connection import get_database; s=GridSettings(); db=get_database(s); t=db[s.topology_collection].count_documents({}); o=db[s.oncall_collection].count_documents({}); print(f'{t},{o}')"
    $CountsRaw = (& $PythonExe -c $SeedCheckScript 2>$null | Select-Object -Last 1)
    if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($CountsRaw)) {
        $NeedsSeed = $true
    } else {
        $Parts = $CountsRaw.Trim().Split(",")
        $TopoCount = [int]$Parts[0]
        $OncallCount = [int]$Parts[1]
        Write-Host "      Existing counts: grid_topology=$TopoCount, oncall_contacts=$OncallCount" -ForegroundColor DarkGray
        if ($TopoCount -eq 0 -or $OncallCount -eq 0) {
            $NeedsSeed = $true
        }
    }
}

if ($NeedsSeed) {
    Write-Host "      Initializing collections & seeding Bengaluru topology + on-call contacts..." -ForegroundColor Cyan
    & $PythonExe -m scripts.seed_topology --init-collections --verify-idempotency
    if ($LASTEXITCODE -ne 0) {
        Write-Error "scripts/seed_topology.py failed with exit code $LASTEXITCODE."
        exit 1
    }
    Write-Host "[OK] Topology and on-call contacts seeded cleanly." -ForegroundColor Green
} else {
    Write-Host "[OK] Topology and on-call contacts already populated (use -ForceSeed to re-seed)." -ForegroundColor Green
}

# 4. Launch the 4 services in separate labeled PowerShell windows
Write-Host "[4/4] Launching 4 SCADA Control Room services in separate windows..." -ForegroundColor Yellow

function Start-LabeledWindow {
    param(
        [string]$WindowTitle,
        [string]$CommandBody
    )
    $EscapedRoot = $RepoRoot.Replace("'", "''")
    $EscapedTitle = $WindowTitle.Replace("'", "''")
    $FullScript = "`$Host.UI.RawUI.WindowTitle = '$EscapedTitle'; Set-Location '$EscapedRoot'; Write-Host '=== $EscapedTitle ===' -ForegroundColor Cyan; $CommandBody"
    Start-Process -FilePath "powershell.exe" -ArgumentList @("-NoExit", "-ExecutionPolicy", "Bypass", "-Command", $FullScript) | Out-Null
}

# Service 1: FastAPI Action Callback API
if (Test-Path $VenvUvicorn) {
    $ApiCmd = "& '$VenvUvicorn' src.alerts.action_api:app --host 0.0.0.0 --port $ApiPort"
} else {
    $ApiCmd = "& '$PythonExe' -m uvicorn src.alerts.action_api:app --host 0.0.0.0 --port $ApiPort"
}
Start-LabeledWindow -WindowTitle "[1/4] Grid Risk - Action API (:$ApiPort)" -CommandBody $ApiCmd

# Service 2: Change Stream Alert Watcher (multi-channel ntfy / Email / Telegram)
$WatcherFlags = "--collection grid_incidents --poll-fallback"
if ($ResetToken) { $WatcherFlags += " --reset-token" }
if ($DryRun) { $WatcherFlags += " --notifier-dry-run --telegram-dry-run" }
$WatcherCmd = "& '$PythonExe' -m src.alerts.watcher $WatcherFlags"
Start-LabeledWindow -WindowTitle "[2/4] Grid Risk - Change Stream Watcher" -CommandBody $WatcherCmd

# Service 3: Real-Time Telemetry Streamer & Auto-Verifier
$RealtimeFlags = "--interval-seconds $IntervalSeconds --window-minutes 1"
if ($DryRun) { $RealtimeFlags += " --dry-run" }
$RealtimeCmd = "& '$PythonExe' -m scripts.run_realtime $RealtimeFlags"
Start-LabeledWindow -WindowTitle "[3/4] Grid Risk - Real-Time Streamer & Verifier" -CommandBody $RealtimeCmd

# Service 4: Streamlit SCADA Control Room Dashboard
if (Test-Path $VenvStreamlit) {
    $UiCmd = "& '$VenvStreamlit' run src/ui/dashboard.py --server.port $DashboardPort"
} else {
    $UiCmd = "& '$PythonExe' -m streamlit run src/ui/dashboard.py --server.port $DashboardPort"
}
Start-LabeledWindow -WindowTitle "[4/4] Grid Risk - SCADA Control Room (:$DashboardPort)" -CommandBody $UiCmd

# 5. Clear Startup Summary
Write-Host ""
Write-Host "=================================================================" -ForegroundColor Green
Write-Host "   ALL 4 SERVICES LAUNCHED SUCCESSFULLY                          " -ForegroundColor Green
Write-Host "=================================================================" -ForegroundColor Green
Write-Host "  1. SCADA Control Room UI : http://localhost:$DashboardPort" -ForegroundColor White
Write-Host "  2. FastAPI Action API    : http://localhost:$ApiPort/docs  (GET /health)" -ForegroundColor White
Write-Host "  3. Alert Watcher         : Watching grid_incidents (Change Stream + poll fallback)" -ForegroundColor White
Write-Host "  4. Real-Time Streamer    : Streaming every ${IntervalSeconds}s + auto-verifying recoveries" -ForegroundColor White
Write-Host ""
Write-Host "  Alert Mode               : $(if ($DryRun) { 'DRY-RUN (Console only)' } else { 'Driven by .env (NTFY_ENABLED / SMTP_HOST / TELEGRAM_BOT_TOKEN)' })" -ForegroundColor Cyan
Write-Host "  3-Min Demo Script        : docs\DEMO_WALKTHROUGH.md" -ForegroundColor Cyan
Write-Host "  Tip                      : Close the 4 spawned PowerShell windows (or Ctrl+C in each) to stop." -ForegroundColor DarkGray
Write-Host "=================================================================" -ForegroundColor Green
Write-Host ""
