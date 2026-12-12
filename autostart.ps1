param(
    [ValidateSet("install", "uninstall", "status")]
    [string]$Action = "install"
)

$ErrorActionPreference = "Stop"
$TaskName = "GPU_Apps_Hub"
$HubRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$HubScript = Join-Path $HubRoot "hub.py"
$LogFile = Join-Path $HubRoot "logs\hub.log"

if ($Action -eq "status") {
    $t = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if (-not $t) {
        Write-Output "Task '$TaskName' is not registered."
        exit 1
    }
    $t | Select-Object TaskName, State | Format-Table -AutoSize
    Get-ScheduledTaskInfo -TaskName $TaskName | Select-Object LastRunTime, LastTaskResult | Format-Table -AutoSize
    exit 0
}

if ($Action -eq "uninstall") {
    $t = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if ($t) {
        Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
        Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false
        Write-Output "Unregistered scheduled task '$TaskName'."
    } else {
        Write-Output "Task '$TaskName' was not registered."
    }
    exit 0
}

$pythonw = (Get-Command pythonw -ErrorAction Stop).Source
$argLine = "`"$HubScript`" --log-file `"$LogFile`""

$taskAction = New-ScheduledTaskAction -Execute $pythonw -Argument $argLine -WorkingDirectory $HubRoot
$taskTrigger = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
$taskSettings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -ExecutionTimeLimit ([TimeSpan]::Zero) `
    -MultipleInstances IgnoreNew `
    -RestartCount 3 `
    -RestartInterval (New-TimeSpan -Minutes 1) `
    -StartWhenAvailable

Register-ScheduledTask `
    -TaskName $TaskName `
    -Action $taskAction `
    -Trigger $taskTrigger `
    -Settings $taskSettings `
    -Description "GPU Apps Hub reverse proxy and VRAM/RAM coordinator for Strata, ComfyUI, and ACE Music" `
    -Force | Out-Null

Write-Output "Registered scheduled task '$TaskName' ($pythonw $argLine)"
