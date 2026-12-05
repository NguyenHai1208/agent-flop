# Tạo VÍ FLOP MỚI cho agent (bỏ ví cũ). Seed chỉ vào clipboard -> bạn dán vào GitHub Secret FLOP_WALLET_SEED_HEX.
# Cần đã chạy setup_windows.ps1 một lần (có Python + lịch xin faucet). Chạy trong PowerShell:
#   Invoke-WebRequest https://raw.githubusercontent.com/NguyenHai1208/agent-flop/main/tools/new_wallet_windows.ps1 -OutFile new_wallet_windows.ps1
#   powershell -ExecutionPolicy Bypass -File .\new_wallet_windows.ps1

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12
$Py = $null
foreach ($c in @((Join-Path $env:LOCALAPPDATA "flop-python\python.exe"), (Join-Path $env:LOCALAPPDATA "Programs\Python\Python312\python.exe"))) {
    if (Test-Path $c) { $Py = $c; break }
}
if (-not $Py) { throw "Chưa có Python — chạy setup_windows.ps1 trước." }
$Dir = Join-Path $env:USERPROFILE "agent-flop-main"

Write-Host "Tải code mới nhất..." -ForegroundColor Cyan
$Zip = Join-Path $env:TEMP "agent-flop.zip"
Invoke-WebRequest "https://github.com/NguyenHai1208/agent-flop/archive/refs/heads/main.zip" -OutFile $Zip
Expand-Archive $Zip -DestinationPath $env:USERPROFILE -Force

Push-Location $Dir
$env:PYTHONIOENCODING = "utf-8"
& $Py tools\new_wallet.py
$code = $LASTEXITCODE
Pop-Location
if ($code -ne 0) { throw "Tạo ví chưa xong (mã $code) — xem dòng báo lỗi ở trên." }
