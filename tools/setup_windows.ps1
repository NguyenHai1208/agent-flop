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
$Installed = Join-Path $env:LOCALAPPDATA "Programs\Python\Python312\python.exe"
$EmbedDir = Join-Path $env:LOCALAPPDATA "flop-python"
$Py = Join-Path $EmbedDir "python.exe"
$Dir = Join-Path $env:USERPROFILE "agent-flop-main"

function Step($n, $t) { Write-Host ""; Write-Host "== Bước $n/5: $t ==" -ForegroundColor Cyan }
function Works($exe) { if (-not (Test-Path $exe)) { return $false }; try { & $exe --version *> $null; return $LASTEXITCODE -eq 0 } catch { return $false } }

Step 1 "Python 3.12 (bản giải nén, KHÔNG dùng trình cài MSI — tránh lỗi 2503)"
if (Works $Installed) {
    $Py = $Installed
    Write-Host "Đã có Python cài sẵn: $Py"
} elseif (Works $Py) {
    Write-Host "Đã có: $Py"
} else {
    $Zip = Join-Path $env:TEMP "python-3.12.10-embed-amd64.zip"
    Write-Host "Đang tải Python (~11 MB)..."
    Invoke-WebRequest "https://www.python.org/ftp/python/3.12.10/python-3.12.10-embed-amd64.zip" -OutFile $Zip
    if (Test-Path $EmbedDir) { Remove-Item $EmbedDir -Recurse -Force }
    Expand-Archive $Zip -DestinationPath $EmbedDir -Force
    # Bản giải nén mặc định tắt site-packages: bật "import site" để pip cài thư viện được.
    $Pth = Join-Path $EmbedDir "python312._pth"
    (Get-Content $Pth) -replace '^#\s*import site', 'import site' | Set-Content $Pth -Encoding ASCII
    Write-Host "Đang cài pip..."
    $GetPip = Join-Path $env:TEMP "get-pip.py"
    Invoke-WebRequest "https://bootstrap.pypa.io/get-pip.py" -OutFile $GetPip
    & $Py $GetPip --no-warn-script-location --disable-pip-version-check
    if ($LASTEXITCODE -ne 0) { throw "Cài pip lỗi (mã $LASTEXITCODE)." }
}
& $Py --version

Step 2 "Tải code agent-flop"
$Zip = Join-Path $env:TEMP "agent-flop.zip"
Invoke-WebRequest "https://github.com/NguyenHai1208/agent-flop/archive/refs/heads/main.zip" -OutFile $Zip
Expand-Archive $Zip -DestinationPath $env:USERPROFILE -Force
Write-Host "Code ở: $Dir"

Step 3 "Thư viện Python (requests, cryptography)"
& $Py -m pip install --disable-pip-version-check --no-warn-script-location --quiet requests cryptography
if ($LASTEXITCODE -ne 0) { throw "pip install lỗi (mã $LASTEXITCODE)." }
Write-Host "Xong."

Step 4 "Ký sẵn 90 ngày xin faucet"
$Signed = Join-Path $env:USERPROFILE ".flop-faucet\faucet_presigned.json"
if ((Test-Path $Signed) -and ((Get-Item $Signed).Length -gt 100000)) {
    Write-Host "Đã có file chữ ký ký sẵn ($Signed) — bỏ qua, KHÔNG cần nhập seed lại. Muốn ký lại thì xoá file đó rồi chạy lại."
} else {
Write-Host "Dán seed AGENT_PRIVATE_KEY khi được hỏi (chuột phải để dán, chữ KHÔNG hiện ra là bình thường), rồi Enter." -ForegroundColor Yellow
Push-Location $Dir
$env:PYTHONIOENCODING = "utf-8"
& $Py tools\presign_faucet.py --expect $Wallet
$code = $LASTEXITCODE
Pop-Location
if ($code -ne 0) { throw "Ký sẵn không xong (mã $code) — xem dòng báo lỗi ở trên." }
}

Step 5 "Đặt lịch tự xin faucet (mỗi 5 phút kiểm tra; gửi theo đợt 20 phút / 20 lượt)"
& (Join-Path $Dir "tools\install_faucet_task.ps1")

Write-Host ""
Write-Host "HOÀN TẤT. Nhật ký: $env:LOCALAPPDATA\flop-faucet\claim.log" -ForegroundColor Green
