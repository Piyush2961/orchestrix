<#
.SYNOPSIS
  Start an Orchestrix worker on Windows, with ONNX Runtime + DirectML for GPU benchmarks.

.DESCRIPTION
  Installs uv if it's missing, syncs the project with the `onnx` extra (which installs
  onnxruntime-directml on Windows), prints what the machine offers (`orx info`), then runs
  `orx worker --auto-tags`, so it consumes the shared task stream plus `windows` and, when
  DirectML is usable, `directml`.

  Run it from the repository root:

      powershell -ExecutionPolicy Bypass -File scripts\windows-worker.ps1 -RedisUrl redis://ctl-host:6379/0

  Stop with Ctrl+C: the worker finishes the task it is running, then exits.
  To keep it running across logons, wrap the same command in a Scheduled Task or a service
  manager such as NSSM.

.PARAMETER RedisUrl
  The Redis the controller uses (sets ORX_REDIS_URL).
.PARAMETER WorkerId
  Defaults to the computer name.
.PARAMETER Concurrency
  Tasks run at once (benchmarks are best measured one at a time).
.PARAMETER Tags
  Extra tags on top of the automatic ones.
#>
param(
    [string]$RedisUrl = $env:ORX_REDIS_URL,
    [string]$WorkerId = $env:COMPUTERNAME,
    [int]$Concurrency = 1,
    [string[]]$Tags = @()
)
$ErrorActionPreference = "Stop"

if (-not $RedisUrl) { $RedisUrl = "redis://localhost:6379/0" }
$env:ORX_REDIS_URL = $RedisUrl

if (-not (Get-Command uv -ErrorAction SilentlyContinue)) {
    Write-Host "Installing uv..."
    powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
    $env:Path = "$env:USERPROFILE\.local\bin;$env:Path"
}

uv sync --extra onnx --no-dev
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

uv run --no-dev orx info

$argsList = @("run", "--no-dev", "orx", "worker", "--id", $WorkerId, "--auto-tags", "-c", $Concurrency)
foreach ($t in $Tags) { $argsList += @("-t", $t) }
Write-Host "Worker $WorkerId -> $RedisUrl"
& uv @argsList
exit $LASTEXITCODE
