# Retail Ops Platform: local bootstrap for Windows
# Starts PostgreSQL in Docker, then runs the weekly replay of UCI Online Retail II.
#
# With no options it does what the scheduled run would do today: it loads every
# week that is due (business date = today minus 835 weeks) and skips the weeks
# that are already loaded.
#
#   .\scripts\seed_and_run.ps1
#   .\scripts\seed_and_run.ps1 -SourceFile C:\path\to\online_retail_II.xlsx
#   .\scripts\seed_and_run.ps1 -BusinessDate 2009-12-28     # the first four weeks only
#   .\scripts\seed_and_run.ps1 -AllWeeks                    # every week of the file
#   .\scripts\seed_and_run.ps1 -FullReload                  # clear everything, load in one transaction
#   .\scripts\seed_and_run.ps1 -SkipDocker                  # PostgreSQL is already running

param(
    [switch]$SkipDocker,
    [string]$SourceFile = '',
    [string]$BusinessDate = '',   # YYYY-MM-DD
    [switch]$AllWeeks,
    [switch]$FullReload
)

$ErrorActionPreference = "Stop"

if ($BusinessDate -and $AllWeeks) {
    Write-Error "Use -BusinessDate or -AllWeeks, not both."
    exit 1
}

if (-not (Test-Path ".env")) {
    Write-Error ".env file not found. Copy .env.example to .env first."
    exit 1
}

if (-not $SkipDocker) {
    Write-Host "Starting infrastructure..." -ForegroundColor Cyan
    Set-Location docker
    docker compose up -d
    Set-Location ..
    Write-Host "Waiting for PostgreSQL to be ready..."
    python -m src.db.wait --timeout 120 --interval 3
    if ($LASTEXITCODE -ne 0) { exit 1 }
}

# The pipeline creates its own tables. It never clears loaded weeks unless
# -FullReload is given. The first run parses the workbook (the slow part);
# later runs reuse the Parquet copy in data/landing.
$flowArgs = @()
if ($SourceFile)    { $flowArgs += @('--source-file', $SourceFile) }
if ($BusinessDate)  { $flowArgs += @('--business-date', $BusinessDate) }
if ($AllWeeks)      { $flowArgs += '--all-weeks' }
if ($FullReload)    { $flowArgs += '--full-reload' }

Write-Host "Running pipeline..." -ForegroundColor Cyan
python -m src.orchestrate.pipeline_flow @flowArgs
if ($LASTEXITCODE -ne 0) {
    Write-Error "Pipeline failed. See the log above."
    exit 1
}

Write-Host ""
Write-Host "Done. Summary of the run:" -ForegroundColor Green
python -m src.db.report
Write-Host "Start the API with: uvicorn src.api.main:app --reload"
Write-Host "Then open: http://localhost:8000/docs"
