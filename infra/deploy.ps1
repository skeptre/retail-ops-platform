<#
.SYNOPSIS
    Creates everything the weekly pipeline needs in Azure and wires it to GitHub.

.DESCRIPTION
    Run this once from the repository root, after `az login`:

        .\infra\deploy.ps1 -BudgetEmail you@example.com

    It is safe to run again: every step either creates what is missing or
    updates what is there. Running it again also rotates the database password.

    What it does, in order:
      1. Checks you are signed in to Azure.
      2. Creates the resource group.
      3. Creates the identity GitHub Actions signs in as (an Entra app with a
         federated credential, so no client secret exists anywhere).
      4. Generates a database password (never printed, never committed).
      5. Deploys infra/main.bicep: storage, PostgreSQL, roles, budget.
      6. Saves the connection details to .env.azure (git-ignored).
      7. Sets the GitHub secrets and variables, if the gh CLI is signed in.

.NOTES
    Nothing here stores a password in the repository. To remove everything
    again, run .\infra\teardown.ps1.
#>
[CmdletBinding()]
param(
    [string]$ResourceGroup = 'rg-retail-ops',
    [string]$Location = 'uksouth',
    [string]$Repo = 'skeptre/retail-ops-platform',
    [string]$Branch = 'master',
    [string]$AppName = 'gh-retail-ops-pipeline',
    [string]$BudgetEmail = '',
    [int]$BudgetAmount = 5
)

$ErrorActionPreference = 'Stop'

function Invoke-Az {
    # Runs an az command and stops the script if it fails. Native commands do
    # not throw in PowerShell, so the exit code has to be checked by hand.
    $output = & az @args
    if ($LASTEXITCODE -ne 0) {
        throw "az $($args -join ' ') failed (exit code $LASTEXITCODE)"
    }
    return $output
}

function Invoke-AzQuiet {
    # For "does this exist yet?" lookups, where a failure is an answer and not
    # an error. Returns $null on failure. Windows PowerShell 5.1 can turn the
    # hidden error text of a native command into a terminating error, so the
    # preference is relaxed inside this function only.
    $ErrorActionPreference = 'Continue'
    $output = & az @args 2>$null
    if ($LASTEXITCODE -ne 0) { return $null }
    return $output
}

function Test-GhSignedIn {
    if (-not (Get-Command gh -ErrorAction SilentlyContinue)) { return $false }
    $ErrorActionPreference = 'Continue'
    & gh auth status 2>$null | Out-Null
    return ($LASTEXITCODE -eq 0)
}

function New-DatabasePassword {
    # 32 characters from letters and digits only, so the password can sit in
    # a connection URL without escaping. Always has upper, lower and a digit,
    # which Azure requires.
    $upper = 'ABCDEFGHJKLMNPQRSTUVWXYZ'
    $lower = 'abcdefghijkmnopqrstuvwxyz'
    $digit = '23456789'
    $all = $upper + $lower + $digit
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    $bytes = New-Object byte[] 32
    $rng.GetBytes($bytes)
    $chars = for ($i = 0; $i -lt 32; $i++) {
        switch ($i) {
            0 { $upper[$bytes[$i] % $upper.Length] }
            1 { $lower[$bytes[$i] % $lower.Length] }
            2 { $digit[$bytes[$i] % $digit.Length] }
            default { $all[$bytes[$i] % $all.Length] }
        }
    }
    return -join $chars
}

# ---------------------------------------------------------------- 1. sign-in

if (-not (Get-Command az -ErrorAction SilentlyContinue)) {
    throw 'The Azure CLI is not installed. Install it with: winget install Microsoft.AzureCLI'
}

$account = Invoke-AzQuiet account show --output json | ConvertFrom-Json
if (-not $account) {
    throw 'Not signed in to Azure. Run "az login" first, then run this script again.'
}

$subscriptionId = $account.id
$tenantId = $account.tenantId
Write-Host "Subscription: $($account.name) ($subscriptionId)" -ForegroundColor Cyan

$answer = Read-Host "Create the retail ops resources in this subscription, in $Location? (y/N)"
if ($answer -notmatch '^[yY]') {
    Write-Host 'Stopped. Nothing was created.'
    exit 0
}

# ------------------------------------------------------- 2. resource group

Write-Host 'Registering resource providers (first time only, can take a minute)...' -ForegroundColor Cyan
foreach ($provider in 'Microsoft.Storage', 'Microsoft.DBforPostgreSQL', 'Microsoft.Consumption') {
    Invoke-Az provider register --namespace $provider --wait | Out-Null
}

Write-Host "Creating resource group $ResourceGroup..." -ForegroundColor Cyan
Invoke-Az group create --name $ResourceGroup --location $Location --output none

# --------------------------------------------- 3. identity for GitHub Actions

Write-Host 'Creating the GitHub Actions identity...' -ForegroundColor Cyan
$appId = Invoke-Az ad app list --display-name $AppName --query '[0].appId' --output tsv
if (-not $appId) {
    $appId = Invoke-Az ad app create --display-name $AppName --query appId --output tsv
}

$principalId = Invoke-AzQuiet ad sp show --id $appId --query id --output tsv
if (-not $principalId) {
    $principalId = Invoke-Az ad sp create --id $appId --query id --output tsv
}

# The federated credential says: trust tokens GitHub issues for workflows
# running on this repository's default branch. GitHub proves who it is with a
# short-lived token, so there is no secret to leak or rotate.
$credentialName = "github-$Branch"
$existing = Invoke-Az ad app federated-credential list --id $appId --query "[?name=='$credentialName'].name" --output tsv
if (-not $existing) {
    $credentialFile = Join-Path ([System.IO.Path]::GetTempPath()) 'retail-ops-federated-credential.json'
    @{
        name      = $credentialName
        issuer    = 'https://token.actions.githubusercontent.com'
        subject   = "repo:${Repo}:ref:refs/heads/$Branch"
        audiences = @('api://AzureADTokenExchange')
    } | ConvertTo-Json | Set-Content -Path $credentialFile -Encoding ascii
    Invoke-Az ad app federated-credential create --id $appId --parameters "@$credentialFile" --output none
    Remove-Item $credentialFile
}

$deployerId = Invoke-AzQuiet ad signed-in-user show --query id --output tsv
if (-not $deployerId) { $deployerId = '' }

# ------------------------------------------------------------- 4. password

$password = New-DatabasePassword

try {
    $myIp = (Invoke-RestMethod -Uri 'https://api.ipify.org' -TimeoutSec 15).Trim()
}
catch {
    $myIp = ''
    Write-Warning 'Could not find your public IP. Add a firewall rule in the portal to connect from this machine.'
}

# --------------------------------------------------------------- 5. deploy

Write-Host 'Deploying storage and PostgreSQL (about 5 to 10 minutes)...' -ForegroundColor Cyan
$deployment = Invoke-Az deployment group create `
    --resource-group $ResourceGroup `
    --name retail-ops `
    --template-file (Join-Path $PSScriptRoot 'main.bicep') `
    --parameters postgresAdminPassword=$password `
                 pipelinePrincipalId=$principalId `
                 deployerPrincipalId=$deployerId `
                 deployerIp=$myIp `
                 budgetContactEmail=$BudgetEmail `
                 budgetAmount=$BudgetAmount `
    --query properties.outputs `
    --output json | ConvertFrom-Json

$storageAccount = $deployment.storageAccountName.value
$server = $deployment.postgresServerName.value
$dbHost = $deployment.postgresHost.value
$dbName = $deployment.postgresDatabase.value
$dbUser = $deployment.postgresAdminUser.value
$databaseUrl = "postgresql://${dbUser}:${password}@${dbHost}:5432/${dbName}?sslmode=require"

# ---------------------------------------------------------- 6. .env.azure

$envFile = Join-Path (Split-Path $PSScriptRoot -Parent) '.env.azure'
@"
# Written by infra/deploy.ps1. Git-ignored. Do not commit or share.
DATABASE_URL=$databaseUrl
LANDING_MODE=azure
AZURE_STORAGE_ACCOUNT=$storageAccount
AZURE_STORAGE_CONTAINER=$($deployment.storageContainerName.value)
"@ | Set-Content -Path $envFile -Encoding ascii
Write-Host "Connection details saved to $envFile" -ForegroundColor Green

# -------------------------------------------------------------- 7. GitHub

$secrets = [ordered]@{
    AZURE_CLIENT_ID       = $appId
    AZURE_TENANT_ID       = $tenantId
    AZURE_SUBSCRIPTION_ID = $subscriptionId
    DATABASE_URL          = $databaseUrl
}
$variables = [ordered]@{
    AZURE_RESOURCE_GROUP  = $ResourceGroup
    AZURE_POSTGRES_SERVER = $server
    AZURE_STORAGE_ACCOUNT = $storageAccount
}

$ghReady = Test-GhSignedIn

if ($ghReady) {
    Write-Host "Setting GitHub secrets and variables on $Repo..." -ForegroundColor Cyan
    foreach ($name in $secrets.Keys) {
        gh secret set $name --repo $Repo --body $secrets[$name]
        if ($LASTEXITCODE -ne 0) { throw "Could not set the GitHub secret $name" }
    }
    foreach ($name in $variables.Keys) {
        gh variable set $name --repo $Repo --body $variables[$name]
        if ($LASTEXITCODE -ne 0) { throw "Could not set the GitHub variable $name" }
    }
}
else {
    Write-Warning 'The gh CLI is not installed or not signed in, so GitHub was not configured.'
    Write-Host "Add these at https://github.com/$Repo/settings/secrets/actions" -ForegroundColor Yellow
    Write-Host '  Secrets:'
    Write-Host "    AZURE_CLIENT_ID       = $appId"
    Write-Host "    AZURE_TENANT_ID       = $tenantId"
    Write-Host "    AZURE_SUBSCRIPTION_ID = $subscriptionId"
    Write-Host '    DATABASE_URL          = (copy the DATABASE_URL line from .env.azure)'
    Write-Host '  Variables:'
    foreach ($name in $variables.Keys) {
        Write-Host "    $name = $($variables[$name])"
    }
}

Write-Host ''
Write-Host 'Done.' -ForegroundColor Green
Write-Host "  Storage account : $storageAccount"
Write-Host "  PostgreSQL      : $dbHost"
Write-Host ''
Write-Host 'Next:'
Write-Host "  1. Open https://github.com/$Repo/actions/workflows/weekly-pipeline.yml"
Write-Host '  2. Press "Run workflow" to do the first load (the schedule then runs every Monday).'
Write-Host '  3. To remove everything: .\infra\teardown.ps1'
