param(
    [int]$Port = 8085,
    [int]$SeedRows = 250000,
    [int]$FrontendPort = 5173
)

$ErrorActionPreference = 'Stop'
$RepoRoot = $PSScriptRoot
$FrontendDir = Join-Path $RepoRoot 'frontend'
$MvnCmd = 'C:\Program Files\JetBrains\IntelliJ IDEA 2025.1.3\plugins\maven\lib\maven3\bin\mvn.cmd'

if (-not (Test-Path $MvnCmd)) {
    $mvnOnPath = Get-Command mvn -ErrorAction SilentlyContinue
    if ($mvnOnPath) {
        $MvnCmd = $mvnOnPath.Source
    } else {
        throw "Maven bulunamadı: $MvnCmd"
    }
}

if (-not (Test-Path (Join-Path $FrontendDir 'node_modules'))) {
    Write-Host '[workbench] frontend/node_modules eksik, npm install çalıştırılıyor...' -ForegroundColor Yellow
    Push-Location $FrontendDir
    try {
        npm install
        if ($LASTEXITCODE -ne 0) {
            throw "npm install başarısız oldu (kod: $LASTEXITCODE)"
        }
    } finally {
        Pop-Location
    }
}

$backendProc = $null
$frontendProc = $null

function Stop-ProcessTree {
    param([System.Diagnostics.Process]$Process, [string]$Label)
    if ($null -eq $Process) { return }
    try {
        if (-not $Process.HasExited) {
            Write-Host "[workbench] $Label durduruluyor (PID: $($Process.Id))..." -ForegroundColor DarkGray
            & taskkill.exe /PID $Process.Id /T /F *> $null
        }
    } catch {
        # Best-effort cleanup
    }
}

try {
    $execArgs = "--port=$Port"
    if ($SeedRows -ne 250000) {
        $execArgs = "$execArgs --seed-rows=$SeedRows"
    }

    $mvnArgLine = "/c `"`"$MvnCmd`" -q compile exec:java `"-Dexec.mainClass=com.engine.parquetduckdb.api.ParquetApiServer`" `"-Dexec.args=$execArgs`"`""
    Write-Host "[workbench] Java ParquetApiServer başlatılıyor (http://127.0.0.1:$Port)..." -ForegroundColor Cyan
    $backendProc = Start-Process -FilePath 'cmd.exe' `
        -ArgumentList $mvnArgLine `
        -WorkingDirectory $RepoRoot `
        -NoNewWindow `
        -PassThru

    $npmArgLine = "/c `"npm run dev -- --port $FrontendPort`""
    Write-Host "[workbench] Vite React Workbench başlatılıyor (http://localhost:$FrontendPort)..." -ForegroundColor Cyan
    $frontendProc = Start-Process -FilePath 'cmd.exe' `
        -ArgumentList $npmArgLine `
        -WorkingDirectory $FrontendDir `
        -NoNewWindow `
        -PassThru

    # Backend sağlık kontrolü
    $healthUrl = "http://127.0.0.1:$Port/api/health"
    $deadline = (Get-Date).AddSeconds(90)
    $backendReady = $false
    while ((Get-Date) -lt $deadline) {
        if ($backendProc.HasExited) {
            throw "ParquetApiServer beklenmedik şekilde kapandı (çıkış kodu: $($backendProc.ExitCode))."
        }
        try {
            $resp = Invoke-RestMethod -Uri $healthUrl -Method Get -TimeoutSec 2 -ErrorAction Stop
            if ($resp.status -eq 'OK') {
                $backendReady = $true
                break
            }
        } catch {
            Start-Sleep -Milliseconds 500
        }
    }

    if ($backendReady) {
        Write-Host ""
        Write-Host "[workbench] Hazır!" -ForegroundColor Green
        Write-Host "  - Backend REST API : http://127.0.0.1:$Port/api/health"
        Write-Host "  - React Workbench  : http://localhost:$FrontendPort"
        Write-Host "  - Çıkmak ve her iki süreci kapatmak için Ctrl+C tuşlarına basın."
        Write-Host ""
    } else {
        Write-Warning "[workbench] Backend sağlık kontrolü zaman aşımına uğradı; süreçler çalışmaya devam ediyor."
    }

    while (-not $backendProc.HasExited -and -not $frontendProc.HasExited) {
        Start-Sleep -Milliseconds 400
    }
} finally {
    Stop-ProcessTree -Process $frontendProc -Label 'Vite Frontend'
    Stop-ProcessTree -Process $backendProc -Label 'ParquetApiServer'
    Write-Host '[workbench] Tüm alt süreçler temizlendi.' -ForegroundColor DarkGray
}
