#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

<#
.SYNOPSIS
The csharp-client suite of the Windows Acceptance workflow: builds the C# client and its tests
(csharp/client/Dh_NetClientTests) with dotnet and runs them on Windows, against an embedded server started from the
Deephaven wheels.

.DESCRIPTION
Builds Dh_NetClientTests and the client in Release with dotnet, for each of its target frameworks (net8.0 and net10.0).
Makes a fresh uv venv for -PythonVersion with the deephaven-server and deephaven-core wheels, with their dependencies at
the versions -Dependencies selects, and starts a server from it on 127.0.0.1:10000 with anonymous logins, as the
Docker-based testCsharpClient task does. Then runs dotnet test, which runs the tests for every target framework (the
project's global.json selects Microsoft.Testing.Platform). The output goes to build/windows-acceptance/csharp-client/
(csharp_client_build.log, csharp_client_tests.log, server.log, server-err.log) and the TRX reports to
build/windows-acceptance/csharp-client/test-results/. Exits 1 if the build fails, the server can't start or any test
fails.

Needs uv, Java 17 or later, the .NET 10 SDK and the .NET 8 runtime, and the wheels
(./gradlew :py-embedded-server:assemble :py-server:assemble).

.EXAMPLE
.github\scripts\windows-acceptance-csharp-client.ps1 -PythonVersion 3.14
#>
param(
    # The Python for the server's venv; any version uv accepts
    [Parameter(Mandatory = $true)]
    [string] $PythonVersion,

    # pinned: the versions the server Docker image installs, which Check CI's Python tests use. newest: the newest
    # releases, as the nightly Python test matrix uses.
    [ValidateSet('pinned', 'newest')]
    [string] $Dependencies = 'pinned'
)

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'
Import-Module (Join-Path $PSScriptRoot 'windows-acceptance.psm1') -Force

$Root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$Build = Join-Path $Root 'build\windows-acceptance\csharp-client'
$Work = Join-Path $Build 'work'
$Results = Join-Path $Build 'test-results'
$TestProject = Join-Path $Root 'csharp\client\Dh_NetClientTests'
$Port = 10000
# The same server settings as the Docker-based testCsharpClient task: anonymous logins
$JvmArgs = @('-Xmx1g', '-DAuthHandlers=io.deephaven.auth.AnonymousAuthenticationHandler')

$wheels = @(Get-DeephavenWheels $Root | Where-Object { (Split-Path $_ -Leaf) -notlike 'pydeephaven-*' })
if (Test-Path $Build) {
    Remove-Item -Recurse -Force $Build
}
New-Item -ItemType Directory -Force -Path $Work, $Results | Out-Null
$env:DOTNET_CLI_TELEMETRY_OPTOUT = '1'
$env:DOTNET_NOLOGO = '1'
$env:PYTHONUTF8 = '1'

# Build first, so a build failure shows as one, before any server starts
Write-Host '=== csharp_client_build'
$buildLog = Join-Path $Build 'csharp_client_build.log'
& dotnet build $TestProject -c Release 2>&1 | Tee-Object -FilePath $buildLog | Out-Host
if ($LASTEXITCODE -ne 0) {
    Publish-CheckReport 'C# client on Windows' @('csharp_client_build') @('csharp_client_build') $buildLog `
        -ReportPattern ': error |Build FAILED'
    Write-Host 'Failed: csharp_client_build'
    exit 1
}

$constraints = if ($Dependencies -eq 'pinned') { Get-DeephavenPins $Root } else { '' }
$python = New-DeephavenVenv (Join-Path $Build 'venv') $PythonVersion $wheels -Constraints $constraints

$failed = @()
$server = $null
try {
    $server = Start-DeephavenServer $python $Port $JvmArgs $Work $Build
    # CommonContextForTests reads the server's address from DH_HOST and DH_PORT
    $env:DH_HOST = '127.0.0.1'
    $env:DH_PORT = "$Port"
    Write-Host '=== csharp_client_tests'
    Push-Location $TestProject
    $ErrorActionPreference = 'Continue'
    try {
        & dotnet test -c Release --no-build --report-trx --results-directory $Results 2>&1 |
            Tee-Object -FilePath (Join-Path $Build 'csharp_client_tests.log') | Out-Host
        if ($LASTEXITCODE -ne 0) { $failed += 'csharp_client_tests' }
    }
    finally {
        $ErrorActionPreference = 'Stop'
        Pop-Location
    }
}
catch {
    Write-Host "The server didn't start: $_"
    $failed += 'server'
}
finally {
    Stop-DeephavenServer $server
}

$summary = Join-Path $Build 'csharp_client_tests_summary.txt'
$lines = @(Get-TrxSummary $Results)
Set-Content -Path $summary -Value $lines -Encoding utf8
$lines | Out-Host

$title = "C# client on Windows (server on Python $PythonVersion, $Dependencies dependencies)"
Publish-CheckReport $title @('csharp_client_build', 'server', 'csharp_client_tests') $failed $summary -ReportPattern '.'
if ($failed.Count -gt 0) {
    Write-Host "Failed: $($failed -join ', ')"
    exit 1
}
