# Retail Ops Platform: local bootstrap for Windows
# Starts PostgreSQL in Docker, then downloads UCI Online Retail II and loads it.
#
#   .\scripts\seed_and_run.ps1
#   .\scripts\seed_and_run.ps1 -SourceFile C:\Downloads\online_retail_II.xlsx
#   .\scripts\seed_and_run.ps1 -SkipDocker

param(
    [switch]$SkipDocker,
    [string]$SourceFile = ''
)

$ErrorActionPreference = "Stop"

if (-not (Test-Path ".env")) {
    Write-Error ".env file not found. Copy .env.example to .env and fill in your values."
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

# The pipeline creates its own tables and replaces all data on every run,
# so there is nothing to clear first. The first run parses the workbook
# (a few minutes); later runs reuse the Parquet copy in data/landing.
Write-Host "Running pipeline..." -ForegroundColor Cyan
if ($SourceFile) {
    python -m src.orchestrate.pipeline_flow --source-file $SourceFile
}
else {
    python -m src.orchestrate.pipeline_flow
}
if ($LASTEXITCODE -ne 0) {
    Write-Error "Pipeline failed. See the log above."
    exit 1
}

Write-Host ""
Write-Host "Done." -ForegroundColor Green
Write-Host "Start the API with: uvicorn src.api.main:app --reload"
Write-Host "Then open: http://localhost:8000/docs"
