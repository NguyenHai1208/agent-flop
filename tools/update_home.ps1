# Cập nhật công cụ xin faucet trên máy nhà lên bản mới nhất. KHÔNG đổi IP đã ghim, file chữ ký, trạng thái hay lịch chạy.
# Chạy trong PowerShell (không cần quyền admin):
#   Invoke-WebRequest https://raw.githubusercontent.com/NguyenHai1208/agent-flop/main/tools/update_home.ps1 -OutFile update_home.ps1
#   powershell -ExecutionPolicy Bypass -File .\update_home.ps1
param([string]$Ref = "main", [int]$WaitSec = 40)
$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12
$TaskName = "FLOP testnet faucet claim"

# Cập nhật đúng thư mục mà lịch đang chạy (mặc định: %USERPROFILE%\agent-flop-main).
$Dir = Join-Path $env:USERPROFILE "agent-flop-main"
$Task = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
if ($Task -and "$($Task.Actions[0].Arguments)" -match '"?([^"]+?)[\\/]tools[\\/]send_presigned_claim\.py') { $Dir = $Matches[1] }
if (Test-Path (Join-Path $Dir ".git")) { throw "Thư mục $Dir là bản git clone - hãy chạy git pull ở đó. Chưa đổi gì." }
$Tool = Join-Path $Dir "tools\send_presigned_claim.py"

# Proxy từng dán thẳng vào đầu file code sẽ mất khi tải bản mới: chuyển sang proxy_url.txt trước (không in ra).
$ProxyFile = Join-Path $env:USERPROFILE ".flop-faucet\proxy_url.txt"
if ((Test-Path $Tool) -and -not (Test-Path $ProxyFile)) {
    $m = Select-String -Path $Tool -Encoding UTF8 -Pattern '^PROXY_URL\s*=\s*["'']([^"'']+)["'']' | Select-Object -First 1
    if ($m) {
        New-Item -ItemType Directory -Force -Path (Split-Path -Parent $ProxyFile) | Out-Null
        Set-Content -Path $ProxyFile -Value $m.Matches[0].Groups[1].Value -Encoding UTF8
        Write-Host "Đã giữ lại cài đặt proxy."
    }
}

Write-Host "Tải code mới nhất..." -ForegroundColor Cyan
$Tmp = Join-Path $env:TEMP "agent-flop-update"
if (Test-Path $Tmp) { Remove-Item $Tmp -Recurse -Force }
New-Item -ItemType Directory -Force -Path $Tmp | Out-Null
$Zip = Join-Path $Tmp "code.zip"
Invoke-WebRequest "https://github.com/NguyenHai1208/agent-flop/archive/refs/heads/$Ref.zip" -OutFile $Zip -UseBasicParsing
Expand-Archive $Zip -DestinationPath $Tmp -Force
$New = (Get-ChildItem $Tmp -Directory | Select-Object -First 1).FullName
if (-not (Select-String -Path (Join-Path $New "tools\send_presigned_claim.py") -Encoding UTF8 -Pattern "def run_watch" -Quiet)) {
    throw "Bản tải về chưa có chức năng canh hàng đợi. Chưa đổi gì."
}
New-Item -ItemType Directory -Force -Path $Dir | Out-Null
Copy-Item (Join-Path $New "*") $Dir -Recurse -Force
Remove-Item $Tmp -Recurse -Force
Write-Host "Đã cập nhật code ở $Dir" -ForegroundColor Green

if (-not $Task) {
    Write-Warning "Chưa có lịch chạy. Đặt lịch: powershell -ExecutionPolicy Bypass -File `"$Dir\tools\install_faucet_task.ps1`""
    return
}
Write-Host "Lịch: $($Task.State). Chạy thử ngay, chờ $WaitSec giây..."
if ($Task.State -ne "Disabled") { Start-ScheduledTask -TaskName $TaskName }
Start-Sleep -Seconds $WaitSec
$Log = Join-Path $env:LOCALAPPDATA "flop-faucet\claim.log"
if (Test-Path $Log) {
    Write-Host "--- Nhật ký (địa chỉ IP đã che) ---" -ForegroundColor Cyan
    Get-Content $Log -Tail 25 -Encoding UTF8 | ForEach-Object { $_ -replace '\b\d{1,3}(\.\d{1,3}){3}\b', '[IP]' }
}
