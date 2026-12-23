#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

<#
.SYNOPSIS
The cpp-client suite of the Windows Acceptance workflow: runs the C++ client's own tests (dhclient_tests.exe, built from
cpp-client/deephaven/tests) on Windows, against an embedded server started from the Deephaven wheels.

.DESCRIPTION
Makes a fresh uv venv for -PythonVersion with the deephaven-server, deephaven-core and pydeephaven wheels, with their
dependencies at the versions -Dependencies selects, starts a server from that venv on 127.0.0.1:10000 with anonymous
logins (as the Docker-based testCppClient task does), and runs <CppInstall>\bin\dhclient_tests.exe against it. The
tests' output goes to build/windows-acceptance/cpp-client/ (cpp_client_tests.log, server.log, server-err.log) and
their JUnit XML report to build/windows-acceptance/cpp-client/test-results/. Exits 1 if the server can't start or any
test fails.

Needs uv, the three wheels (./gradlew :py-embedded-server:assemble :py-server:assemble :py-client:assemble), and the
C++ client's install tree, as the C++ workflow's Windows job builds it.

.EXAMPLE
.github\scripts\windows-acceptance-cpp-client.ps1 -PythonVersion 3.14 -CppInstall C:\dhinstall
#>
param(
    # The Python for the server's venv; any version uv accepts
    [Parameter(Mandatory = $true)]
    [string] $PythonVersion,

    # The C++ client's install tree, with bin\dhclient_tests.exe and the DLLs it needs
    [Parameter(Mandatory = $true)]
    [string] $CppInstall,

    # pinned: the versions the server Docker image installs, which Check CI's Python tests use. newest: the newest
    # releases, as the nightly Python test matrix uses.
    [ValidateSet('pinned', 'newest')]
    [string] $Dependencies = 'pinned'
)

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'
Import-Module (Join-Path $PSScriptRoot 'windows-acceptance.psm1') -Force

$Root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$Build = Join-Path $Root 'build\windows-acceptance\cpp-client'
$Work = Join-Path $Build 'work'
$Results = Join-Path $Build 'test-results'
$Port = 10000
# The same server settings as the Docker-based testCppClient task: anonymous logins
$JvmArgs = @('-Xmx1g', '-DAuthHandlers=io.deephaven.auth.AnonymousAuthenticationHandler')

$testsExe = Join-Path $CppInstall 'bin\dhclient_tests.exe'
if (-not (Test-Path $testsExe)) {
    throw "No $testsExe. Pass -CppInstall the C++ client's install tree."
}
$wheels = @(Get-DeephavenWheels $Root)
if (Test-Path $Build) {
    Remove-Item -Recurse -Force $Build
}
New-Item -ItemType Directory -Force -Path $Work, $Results | Out-Null

$constraints = if ($Dependencies -eq 'pinned') { Get-DeephavenPins $Root } else { '' }
$python = New-DeephavenVenv (Join-Path $Build 'venv') $PythonVersion $wheels -Constraints $constraints
$env:PYTHONUTF8 = '1'

$failed = @()
$server = $null
$junit = Join-Path $Results 'TEST-dhclient_tests.xml'
$log = Join-Path $Build 'cpp_client_tests.log'
try {
    $server = Start-DeephavenServer $python $Port $JvmArgs $Work $Build
    # dhclient_tests reads the server's address from DH_HOST and DH_PORT
    $env:DH_HOST = '127.0.0.1'
    $env:DH_PORT = "$Port"
    Write-Host '=== cpp_client_tests'
    Push-Location $Work
    # The tests log to stderr. Windows PowerShell 5.1 turns redirected stderr into errors, which 'Stop' would make
    # fatal, so the exit code alone decides the result.
    $ErrorActionPreference = 'Continue'
    try {
        # Catch2 writes the JUnit report to the file; the console gets the tests' own output
        & $testsExe --reporter junit --out $junit 2>&1 | Tee-Object -FilePath $log | Out-Host
        # Catch2's exit code is the number of failed test cases, so anything but 0 is a failure
        if ($LASTEXITCODE -ne 0) { $failed += 'cpp_client_tests' }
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

# Summarize the JUnit report for the log and the run summary
$summary = Join-Path $Build 'cpp_client_tests_summary.txt'
$lines = @()
if (Test-Path $junit) {
    [xml] $report = Get-Content $junit -Raw
    foreach ($suite in $report.SelectNodes('//testsuite')) {
        $lines += "Ran $($suite.tests) test cases: $($suite.failures) failures, $($suite.errors) errors"
    }
    foreach ($case in $report.SelectNodes('//testcase[failure or error]')) {
        $lines += "FAIL: $($case.classname) $($case.name)"
    }
}
else {
    $lines += 'No JUnit report: the tests did not run.'
}
Set-Content -Path $summary -Value $lines -Encoding utf8
$lines | Out-Host

$title = "C++ client on Windows (server on Python $PythonVersion, $Dependencies dependencies)"
Publish-CheckReport $title @('server', 'cpp_client_tests') $failed $summary -ReportPattern '.'
if ($failed.Count -gt 0) {
    Write-Host "Failed: $($failed -join ', ')"
    exit 1
}
