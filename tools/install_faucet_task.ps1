# Đặt lịch Windows Task Scheduler: mỗi 5 phút chạy tools/send_presigned_claim.py (xin faucet testnet bằng chữ ký
# đã ký sẵn — KHÔNG cần seed). Script tự bỏ qua khi chưa tới giờ, nên chạy dày cũng không gửi thừa yêu cầu.
#
# Chạy một lần trong PowerShell (không cần quyền admin), từ thư mục repo:
#   powershell -ExecutionPolicy Bypass -File tools\install_faucet_task.ps1
# Gỡ lịch:
#   Unregister-ScheduledTask -TaskName "FLOP testnet faucet claim" -Confirm:$false
# Nhật ký: %LOCALAPPDATA%\flop-faucet\claim.log

$ErrorActionPreference = "Stop"
$TaskName = "FLOP testnet faucet claim"
$Repo = Split-Path -Parent $PSScriptRoot
$Script = Join-Path $Repo "tools\send_presigned_claim.py"
# Ưu tiên Python cài bởi tools/setup_windows.ps1; bỏ "python.exe" giả của Microsoft Store (WindowsApps).
$Python = Join-Path $env:LOCALAPPDATA "flop-python\python.exe"
if (-not (Test-Path $Python)) { $Python = Join-Path $env:LOCALAPPDATA "Programs\Python\Python312\python.exe" }
if (-not (Test-Path $Python)) {
    $Python = (Get-Command python -ErrorAction SilentlyContinue).Source
    if (-not $Python -or $Python -like "*WindowsApps*") { throw "Chưa có Python — chạy tools\setup_windows.ps1 trước." }
}
$LogDir = Join-Path $env:LOCALAPPDATA "flop-faucet"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
$Log = Join-Path $LogDir "claim.log"

if (-not (Test-Path (Join-Path $env:USERPROFILE ".flop-faucet\faucet_presigned.json"))) {
    Write-Warning "Chưa có file chữ ký ký sẵn. Chạy trước: python tools\presign_faucet.py --expect <địa chỉ ví agent>"
}

# pythonw.exe chạy KHÔNG mở cửa sổ (trước đây cmd.exe hiện cửa sổ đen mỗi 5 phút); script tự ghi nhật ký (--log).
$PythonW = Join-Path (Split-Path -Parent $Python) "pythonw.exe"
if (-not (Test-Path $PythonW)) { $PythonW = $Python }
$Arg = "`"$Script`" --log `"$Log`""
$Action = New-ScheduledTaskAction -Execute $PythonW -Argument $Arg -WorkingDirectory $Repo
$Trigger = New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) -RepetitionInterval (New-TimeSpan -Minutes 5)
$Settings = New-ScheduledTaskSettingsSet -WakeToRun -StartWhenAvailable -MultipleInstances IgnoreNew `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 15) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries

Register-ScheduledTask -TaskName $TaskName -Action $Action -Trigger $Trigger -Settings $Settings `
    -Description "Gửi yêu cầu xin faucet FLOP testnet đã ký sẵn khi tới giờ (không lưu seed)." -Force | Out-Null

Write-Host "Đã đặt lịch '$TaskName': mỗi 5 phút (script tự xin theo đợt 20 phút, so le với GitHub), đánh thức máy nếu đang ngủ, chạy bù nếu lỡ giờ."
Write-Host "Nhật ký: $Log"
