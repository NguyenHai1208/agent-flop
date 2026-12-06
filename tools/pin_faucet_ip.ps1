# Ghim IP xin faucet: tải code mới nhất rồi ghi IP được phép gửi (mặc định = IP công khai hiện tại của máy).
# Từ đó lịch xin faucet CHỈ gửi khi máy ra mạng bằng đúng IP này; khác IP thì bỏ qua lượt (không mất chữ ký).
# Chạy trong PowerShell:
#   Invoke-WebRequest https://raw.githubusercontent.com/NguyenHai1208/agent-flop/main/tools/pin_faucet_ip.ps1 -OutFile pin_faucet_ip.ps1
#   powershell -ExecutionPolicy Bypass -File .\pin_faucet_ip.ps1                 (ghim IP hiện tại)
#   powershell -ExecutionPolicy Bypass -File .\pin_faucet_ip.ps1 -Ip 1.2.3.4     (ghim IP chỉ định)
#   powershell -ExecutionPolicy Bypass -File .\pin_faucet_ip.ps1 -Ip off         (bỏ ghim)
param([string]$Ip = "auto")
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
$env:PYTHONIOENCODING = "utf-8"
& $Py -m pip install --disable-pip-version-check --no-warn-script-location --quiet pysocks   # cho proxy socks5://
& $Py (Join-Path $Dir "tools\send_presigned_claim.py") --set-ip $Ip
if ($LASTEXITCODE -ne 0) { throw "Ghim IP chưa xong (mã $LASTEXITCODE)." }
