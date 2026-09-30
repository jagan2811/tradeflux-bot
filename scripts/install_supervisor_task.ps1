# Registers (or updates) the "Nexus Trading Bot" scheduled task, which runs
# scripts/supervisor.py hidden: at logon, and every 5 minutes after (the
# supervisor refuses to run twice, so the repeat only matters if it died).
# The supervisor keeps api_server, monitor_loop and trading_engine running.
#
# Run from the project folder:  powershell -ExecutionPolicy Bypass -File scripts\install_supervisor_task.ps1
# Remove:                       Unregister-ScheduledTask -TaskName "Nexus Trading Bot" -Confirm:$false

$ErrorActionPreference = "Stop"
$projectRoot = Split-Path -Parent $PSScriptRoot
$python = (Get-Command python -ErrorAction Stop).Source
$pythonw = Join-Path (Split-Path -Parent $python) "pythonw.exe"
if (-not (Test-Path $pythonw)) { throw "pythonw.exe not found next to $python" }

$user = "$env:USERDOMAIN\$env:USERNAME"
$action = New-ScheduledTaskAction -Execute $pythonw -Argument "-m scripts.supervisor" -WorkingDirectory $projectRoot
$atLogon = New-ScheduledTaskTrigger -AtLogOn -User $user
$every5Minutes = New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) -RepetitionInterval (New-TimeSpan -Minutes 5)
$settings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable `
    -ExecutionTimeLimit (New-TimeSpan -Seconds 0) -MultipleInstances IgnoreNew `
    -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1)
$principal = New-ScheduledTaskPrincipal -UserId $user -LogonType Interactive -RunLevel Limited

Register-ScheduledTask -TaskName "Nexus Trading Bot" -Action $action -Trigger @($atLogon, $every5Minutes) `
    -Settings $settings -Principal $principal -Force `
    -Description "Keeps the Nexus trading bot's API, monitor and engine running (scripts/supervisor.py)." | Out-Null

Write-Output "Registered 'Nexus Trading Bot' ($pythonw -m scripts.supervisor in $projectRoot)."
