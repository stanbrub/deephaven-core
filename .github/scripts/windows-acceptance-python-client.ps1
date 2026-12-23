#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

<#
.SYNOPSIS
The python-client suite of the Windows Acceptance workflow: runs pydeephaven's own tests (py/client/tests) on Windows,
against an embedded server started from the Deephaven wheels.

.DESCRIPTION
Makes a fresh uv venv for -PythonVersion with the deephaven-server, deephaven-core and pydeephaven wheels and the
packages in .github/py-test-matrix/requirements-test-client.txt, with their dependencies at the versions -Dependencies
selects, starts a server from that venv on 127.0.0.1:10000 with
the settings the Docker-based testPyClient task uses, and runs py/client/tests under xmlrunner. The tests' output goes
to build/windows-acceptance/python-client/ (python_client_tests.log, server.log, server-err.log) and their JUnit XML
reports to build/windows-acceptance/python-client/test-results/. Exits 1 if the server can't start or any test fails.

Needs uv and the three wheels: ./gradlew :py-embedded-server:assemble :py-server:assemble :py-client:assemble

.EXAMPLE
.github\scripts\windows-acceptance-python-client.ps1 -PythonVersion 3.14
#>
param(
    # Any version uv accepts, for example 3.10, 3.14 or 3.14t (free-threaded)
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
$Build = Join-Path $Root 'build\windows-acceptance\python-client'
$Work = Join-Path $Build 'work'
$Results = Join-Path $Build 'test-results'
$Port = 10000
# The same server settings as the Docker-based testPyClient task: anonymous and PSK logins, PSK "deephaven"
$AuthHandlers = @(
    'io.deephaven.auth.AnonymousAuthenticationHandler',
    'io.deephaven.authentication.psk.PskAuthenticationHandler'
) -join ','
$JvmArgs = @(
    '-Xmx1g',
    "-DAuthHandlers=$AuthHandlers",
    '-Dauthentication.psk=deephaven',
    '-DSystemicObjectTracker.enabled=true'
)

$wheels = @(Get-DeephavenWheels $Root)
if (Test-Path $Build) {
    Remove-Item -Recurse -Force $Build
}
New-Item -ItemType Directory -Force -Path $Work, $Results | Out-Null

$constraints = if ($Dependencies -eq 'pinned') { Get-DeephavenPins $Root } else { '' }
$testPackages = @(Get-Content (Join-Path $Root '.github\py-test-matrix\requirements-test-client.txt') |
    ForEach-Object { ($_ -split '#', 2)[0].Trim() } | Where-Object { $_ })
$python = New-DeephavenVenv (Join-Path $Build 'venv') $PythonVersion $wheels -Constraints $constraints `
    -ExtraPackages $testPackages
& $python -VV
# Output goes to a pipe rather than a console. Python before 3.15 then writes in the Windows code page; UTF-8 mode
# makes it write UTF-8, as on a console.
$env:PYTHONUTF8 = '1'

# Run from a copy of the tests, so the files they write don't land in the source tree
Copy-Item -Recurse (Join-Path $Root 'py\client\tests') $Work
$failed = @()
$server = $null
try {
    $server = Start-DeephavenServer $python $Port $JvmArgs $Work $Build
    # Point the tests at this server, whatever DH_HOST and DH_PORT the calling shell has
    $env:DH_HOST = '127.0.0.1'
    $env:DH_PORT = "$Port"
    # The same test run as the nightly Python test matrix's client suite
    $testArgs = @('-m', 'xmlrunner', 'discover', 'tests', '-v', '-o', $Results)
    if (-not (Invoke-Check 'python_client_tests' $python $testArgs $Work $Build)) { $failed += 'python_client_tests' }
}
catch {
    Write-Host "The server didn't start: $_"
    $failed += 'server'
}
finally {
    Stop-DeephavenServer $server
}

$report = Join-Path $Build 'python_client_tests.log'
$title = "Python client on Windows (Python $PythonVersion, $Dependencies dependencies)"
$unittestSummary = '^(Ran \d+ tests|OK|FAILED|FAIL:|ERROR:)'
Publish-CheckReport $title @('server', 'python_client_tests') $failed $report -ReportPattern $unittestSummary
if ($failed.Count -gt 0) {
    Write-Host "Failed: $($failed -join ', ')"
    exit 1
}
