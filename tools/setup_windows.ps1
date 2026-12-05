# Cài MỘT LẦN trên Windows: Python 3.12 (nếu chưa có) -> code agent-flop -> thư viện -> ký sẵn 90 ngày xin faucet
# -> đặt lịch tự gửi. Không cần Git, không cần quyền admin. Seed chỉ gõ (ẩn) vào bước ký sẵn, không lưu ra file.
#
# Chạy trong PowerShell:
#   Invoke-WebRequest https://raw.githubusercontent.com/NguyenHai1208/agent-flop/main/tools/setup_windows.ps1 -OutFile setup_windows.ps1
#   powershell -ExecutionPolicy Bypass -File .\setup_windows.ps1

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"            # tải nhanh hơn nhiều trên Windows PowerShell 5
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12
$Wallet = "5HUnkR5zmDQt82nPNRcmxeUxdQPJMCRfjTLUQywfy7gqvBQM"
$Py = Join-Path $env:LOCALAPPDATA "Programs\Python\Python312\python.exe"
$Dir = Join-Path $env:USERPROFILE "agent-flop-main"

function Step($n, $t) { Write-Host ""; Write-Host "== Bước $n/5: $t ==" -ForegroundColor Cyan }

Step 1 "Python 3.12"
if (Test-Path $Py) {
    Write-Host "Đã có: $Py"
} else {
    $Setup = Join-Path $env:TEMP "python-3.12.10-amd64.exe"
    Write-Host "Đang tải bộ cài Python (~25 MB)..."
    Invoke-WebRequest "https://www.python.org/ftp/python/3.12.10/python-3.12.10-amd64.exe" -OutFile $Setup
    Write-Host "Đang cài (1-2 phút, không hiện cửa sổ)..."
    $p = Start-Process $Setup -ArgumentList "/quiet InstallAllUsers=0 PrependPath=1 Include_launcher=0 Include_test=0" -Wait -PassThru
    if (-not (Test-Path $Py)) {
        Write-Host "Cài im lặng không xong (mã $($p.ExitCode)). Mở cửa sổ cài: tick 'Add python.exe to PATH' rồi bấm Install Now." -ForegroundColor Yellow
        Start-Process $Setup -ArgumentList "InstallAllUsers=0 PrependPath=1 Include_launcher=0" -Wait
    }
    if (-not (Test-Path $Py)) { throw "Không thấy Python ở $Py sau khi cài. Chụp màn hình gửi lại." }
}
& $Py --version

Step 2 "Tải code agent-flop"
$Zip = Join-Path $env:TEMP "agent-flop.zip"
Invoke-WebRequest "https://github.com/NguyenHai1208/agent-flop/archive/refs/heads/main.zip" -OutFile $Zip
Expand-Archive $Zip -DestinationPath $env:USERPROFILE -Force
Write-Host "Code ở: $Dir"

Step 3 "Thư viện Python (requests, cryptography)"
& $Py -m pip install --user --disable-pip-version-check --quiet requests cryptography
if ($LASTEXITCODE -ne 0) { throw "pip install lỗi (mã $LASTEXITCODE)." }
Write-Host "Xong."

Step 4 "Ký sẵn 90 ngày xin faucet"
Write-Host "Dán seed AGENT_PRIVATE_KEY khi được hỏi (chuột phải để dán, chữ KHÔNG hiện ra là bình thường), rồi Enter." -ForegroundColor Yellow
Push-Location $Dir
$env:PYTHONIOENCODING = "utf-8"
& $Py tools\presign_faucet.py --expect $Wallet
$code = $LASTEXITCODE
Pop-Location
if ($code -ne 0) { throw "Ký sẵn không xong (mã $code) — xem dòng báo lỗi ở trên." }

Step 5 "Đặt lịch tự xin faucet (mỗi 5 phút kiểm tra; gửi theo đợt 20 phút / 20 lượt)"
& (Join-Path $Dir "tools\install_faucet_task.ps1")

Write-Host ""
Write-Host "HOÀN TẤT. Nhật ký: $env:LOCALAPPDATA\flop-faucet\claim.log" -ForegroundColor Green
