#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

<#
.SYNOPSIS
CI only, for the Python Server (Windows) workflow. Makes a fresh venv, installs the Deephaven wheels and the test
dependencies, then runs the suites with .github/py-test-matrix/run-tests-venv.ps1.

.DESCRIPTION
The Windows counterpart of py-test-matrix.sh. Developers call run-tests-venv.ps1 in their own venv instead.
Runs every suite in -Suites, even after one fails, and exits 1 if any failed.

Needs uv and the three wheels: ./gradlew :py-embedded-server:assemble :py-server:assemble :py-client:assemble
(built on Linux; the workflow downloads them into py/).

.EXAMPLE
.github\scripts\py-test-windows.ps1 -PythonVersion 3.14

.EXAMPLE
.github\scripts\py-test-windows.ps1 -PythonVersion 3.14 -Suites server -Tests tests.test_time
#>
param(
    # Any version uv accepts, for example 3.10, 3.14 or 3.14t (free-threaded)
    [Parameter(Mandatory = $true)]
    [string] $PythonVersion,

    [ValidateSet('server', 'embedded-server')]
    [string[]] $Suites = @('server', 'embedded-server'),

    # Optional unittest names for the server suite. Default: all that can run on Windows.
    [string[]] $Tests = @()
)

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'

$Root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$Venv = Join-Path $Root "py\server\build\py-test-windows\$PythonVersion\venv"

# deephaven-server pins deephaven-core to its own version, so all three wheels must come from one build.
$wheels = foreach ($pattern in @('embedded-server\build\wheel\deephaven_server-*.whl',
        'server\build\wheel\deephaven_core-*.whl', 'client\build\wheel\pydeephaven-*.whl')) {
    $found = @(Get-ChildItem (Join-Path $Root "py\$pattern") -ErrorAction SilentlyContinue)
    if ($found.Count -ne 1) {
        throw ("Expected one py\$pattern, found $($found.Count). " +
            'Run: ./gradlew :py-embedded-server:assemble :py-server:assemble :py-client:assemble')
    }
    $found[0].FullName
}

if (Test-Path $Venv) {
    Remove-Item -Recurse -Force $Venv
}
# --managed-python uses uv's own Python build, at the newest patch release. Without it, uv takes any matching installed
# Python, which can be many patches old.
& uv venv --quiet --managed-python --python $PythonVersion $Venv
if ($LASTEXITCODE -ne 0) { throw "uv venv failed for Python $PythonVersion" }
& uv pip install --quiet --python $Venv @wheels
if ($LASTEXITCODE -ne 0) { throw 'Installing the Deephaven wheels failed' }
# One at a time, so a package with no wheel for this Python doesn't block the rest. Tests that need it skip or fail.
foreach ($line in Get-Content (Join-Path $Root '.github\py-test-matrix\requirements-test-server.txt')) {
    $req = ($line -split '#', 2)[0].Trim()
    if (-not $req) { continue }
    & uv pip install --quiet --python $Venv $req
    if ($LASTEXITCODE -ne 0) { Write-Host "Skipping ${req}: not installable on $PythonVersion" }
}

$env:VIRTUAL_ENV = $Venv
$env:PATH = (Join-Path $Venv 'Scripts') + ';' + $env:PATH

$runner = Join-Path $Root '.github\py-test-matrix\run-tests-venv.ps1'
$failed = @()
foreach ($suite in $Suites) {
    Write-Host "=== $suite suite"
    try {
        if ($suite -eq 'server') {
            & $runner $suite @Tests
        }
        else {
            & $runner $suite
        }
        if ($LASTEXITCODE -ne 0) { $failed += $suite }
    }
    catch {
        Write-Host "The $suite suite could not run: $_"
        $failed += $suite
    }
}
if ($failed.Count -gt 0) {
    Write-Host "Failed: $($failed -join ', ')"
    exit 1
}
