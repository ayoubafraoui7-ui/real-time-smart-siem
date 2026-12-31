# Run only on a dedicated test cluster, with explicit authorization.
[CmdletBinding(SupportsShouldProcess, ConfirmImpact='High')]
param(
    [Parameter(Mandatory)][string]$JobId,
    [Parameter(Mandatory)][string]$Label,
    [Parameter(Mandatory)][string]$Savepoint,
    [switch]$Manual,
    [ValidateSet(25,50,100)][int]$Rate=100,
    [ValidateRange(0,20)][int]$PauseSeconds=0
)
$ErrorActionPreference='Stop'
function Get-EpochSeconds { [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()/1000 }
$base="http://localhost:8081/jobs/$JobId"
$file="results/$Label.jsonl"
$target="results/${Label}_fault.json"
if ((Test-Path $target) -or !(Test-Path "$Savepoint/_metadata")) { throw 'Check savepoint and output path' }
if (!$PSCmdlet.ShouldProcess('siem-flink-taskmanager','Simulate outage during test load')) { return }
$initial=Get-Content $file -First 1 | ConvertFrom-Json
while ((Get-EpochSeconds) -lt ($initial.time+83)) { Start-Sleep -Milliseconds 500 }
function Wait-DemoKey([string]$Key,[double]$Deadline) {
    while ((Get-EpochSeconds) -lt $Deadline) {
        if ([Console]::KeyAvailable -and [Console]::ReadKey($true).Key.ToString() -eq $Key) { return $true }
        Start-Sleep -Milliseconds 150
    }
    return $false
}
if ($Manual) {
    if ([Console]::IsInputRedirected) { throw 'Terminal interactif requis' }
    while ([Console]::KeyAvailable) { [void][Console]::ReadKey($true) }
    Write-Host 'DIRECT : touche A pour ARRETER le TaskManager sous 20 s. Sinon aucune panne.' -ForegroundColor Yellow
    if (!(Wait-DemoKey 'A' ((Get-EpochSeconds)+20))) { throw 'Aucune panne demandee' }
}
$s=Get-Content $file -Tail 1 | ConvertFrom-Json
$jobs=@((Invoke-RestMethod http://localhost:8081/jobs/overview).jobs | Where-Object state -eq RUNNING)
$cp=(Invoke-RestMethod "$base/checkpoints").latest.completed
if (!$cp -or !$s.counts -or @($s.lag).Count -ne 3 -or $s.job -ne $JobId -or
    $s.counts.restored -ne $initial.counts.restored -or
    $jobs.Count -ne 1 -or $jobs[0].jid -ne $JobId -or $initial.job -ne $JobId -or
    $cp.num_acknowledged_subtasks -ne $jobs[0].tasks.total -or
    ((Get-EpochSeconds)-$cp.latest_ack_timestamp/1000) -gt 30 -or
    $jobs[0].tasks.running -ne $jobs[0].tasks.total -or $s.counts.failed -ne $initial.counts.failed -or
    ($s.lag | Measure-Object -Sum).Sum -gt (22*$Rate) -or $cp.end_to_end_duration -gt 10000 -or
    ((Get-EpochSeconds)-$s.time) -gt 10 -or ((Get-EpochSeconds)-$initial.time) -gt 110) {
    throw 'Unstable load, stale sample or other job'
}
$info=[ordered]@{before=$cp.id;start=Get-EpochSeconds}
if ($Manual -or $PauseSeconds) {
    $stopped=$false
    try {
        docker stop -t 0 siem-flink-taskmanager
        if ($LASTEXITCODE -ne 0) { throw 'Stop failed' }
        $stopped=$true
        $info.stopped=Get-EpochSeconds
        docker inspect --format 'Etat Docker {{.Name}} = {{.State.Status}}' siem-flink-taskmanager
        if ($Manual) {
            Write-Host 'TaskManager ARRETE. Touche R pour REDEMARRER. Secours automatique dans 20 s.' -ForegroundColor Yellow
            $info.manualRestart=Wait-DemoKey 'R' ($info.stopped+20)
        } else {
            Write-Host "TaskManager ARRETE pendant $PauseSeconds s"
            Start-Sleep -Seconds $PauseSeconds
        }
    } finally {
        if ($stopped) {
            $info.startRequested=Get-EpochSeconds
            docker start siem-flink-taskmanager
            if ($LASTEXITCODE -ne 0) { throw 'Relancer docker start siem-flink-taskmanager' }
            docker inspect --format 'Etat Docker {{.Name}} = {{.State.Status}}' siem-flink-taskmanager
            Write-Host 'TaskManager relance. Suivre la restauration Flink.'
        }
    }
} else {
    docker restart -t 0 siem-flink-taskmanager
    if ($LASTEXITCODE -ne 0) { throw 'Restart failed' }
}
$info.container=Get-EpochSeconds
while (((Get-EpochSeconds)-$info.start) -lt 240) {
    $job=Invoke-RestMethod $base
    $latest=(Invoke-RestMethod "$base/checkpoints").latest
    if ($job.state -eq 'RUNNING' -and @($job.vertices | Where-Object status -ne RUNNING).Count -eq 0 -and
        $latest.restored.restore_timestamp -gt $info.start*1000) {
        if (!$info.running) { $info.running=Get-EpochSeconds; $info.restored=$latest.restored }
        if ($latest.completed.trigger_timestamp -gt $info.start*1000 -and
            $latest.completed.num_acknowledged_subtasks -eq $jobs[0].tasks.total) {
            $info.checkpoint=$latest.completed
            break
        }
    }
    Start-Sleep -Seconds 1
}
$info | ConvertTo-Json -Depth 5 | Set-Content -Encoding UTF8 -Path $target
if (!$info.checkpoint) { throw 'No complete checkpoint within 240 seconds' }
Write-Host "Checkpoint restaure $($info.restored.id) | nouveau checkpoint $($info.checkpoint.id) | $($info.checkpoint.num_acknowledged_subtasks)/$($info.checkpoint.num_subtasks) sous-taches"
