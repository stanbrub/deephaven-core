#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

<#
.SYNOPSIS
The java-client suite of the Windows Acceptance workflow: runs the Java client's integration tests
(java-client/integration-tests) on Windows without Gradle, against an embedded server started from the Deephaven wheels.

.DESCRIPTION
Makes a fresh uv venv for -PythonVersion with the deephaven-server and deephaven-core wheels, with their dependencies at
the versions -Dependencies selects, and starts a server from it on 127.0.0.1:10000 with the settings the Docker-based
integration tests use (anonymous and pre-shared-key logins, key "deephaven"). Then runs the tests as a user's Java
program would: plain java with <TestBundle>\lib\* on the classpath, through the JUnit console launcher. The tests'
output goes to build/windows-acceptance/java-client/ (java_client_tests.log, server.log, server-err.log) and their
JUnit XML report to build/windows-acceptance/java-client/test-results/. Exits 1 if the server can't start or any test
fails.

Not run: TlsTest (needs a second server serving TLS), VmOptionsFileTest (checks the POSIX launcher scripts) and
ExamplesSmokeTest (runs the examples' POSIX launcher scripts).

Needs uv, Java 17 or later, the wheels (./gradlew :py-embedded-server:assemble :py-server:assemble) and the test bundle,
which java-client/integration-tests/build/windows-acceptance gets from
./gradlew --init-script .github/scripts/windows-acceptance.init.gradle `
    :java-client-integration-tests:windowsAcceptanceBundle

.EXAMPLE
$bundle = 'java-client\integration-tests\build\windows-acceptance'
.github\scripts\windows-acceptance-java-client.ps1 -PythonVersion 3.14 -TestBundle $bundle
#>
param(
    # The Python for the server's venv; any version uv accepts
    [Parameter(Mandatory = $true)]
    [string] $PythonVersion,

    # The folder windowsAcceptanceBundle wrote, with lib\*.jar
    [Parameter(Mandatory = $true)]
    [string] $TestBundle,

    # pinned: the versions the server Docker image installs, which Check CI's Python tests use. newest: the newest
    # releases, as the nightly Python test matrix uses.
    [ValidateSet('pinned', 'newest')]
    [string] $Dependencies = 'pinned'
)

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'
Import-Module (Join-Path $PSScriptRoot 'windows-acceptance.psm1') -Force

$Root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$Build = Join-Path $Root 'build\windows-acceptance\java-client'
$Work = Join-Path $Build 'work'
$Results = Join-Path $Build 'test-results'
$Port = 10000
# The same server settings as the Docker-based integration tests: anonymous and PSK logins, PSK "deephaven"
$AuthHandlers = @(
    'io.deephaven.auth.AnonymousAuthenticationHandler',
    'io.deephaven.authentication.psk.PskAuthenticationHandler'
) -join ','
$ServerJvmArgs = @('-Xmx1g', "-DAuthHandlers=$AuthHandlers", '-Dauthentication.psk=deephaven')

$lib = Join-Path (Resolve-Path $TestBundle).Path 'lib'
if (-not (Test-Path (Join-Path $lib 'junit-platform-console-*.jar'))) {
    throw "No JUnit console launcher in $lib. Pass -TestBundle the folder windowsAcceptanceBundle wrote."
}
$java = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'bin\java.exe' } else { 'java' }
$wheels = @(Get-DeephavenWheels $Root | Where-Object { (Split-Path $_ -Leaf) -notlike 'pydeephaven-*' })
if (Test-Path $Build) {
    Remove-Item -Recurse -Force $Build
}
New-Item -ItemType Directory -Force -Path $Work, $Results | Out-Null

$constraints = if ($Dependencies -eq 'pinned') { Get-DeephavenPins $Root } else { '' }
$python = New-DeephavenVenv (Join-Path $Build 'venv') $PythonVersion $wheels -Constraints $constraints
$env:PYTHONUTF8 = '1'

# What the Gradle test task gives the test JVM. Each argument is quoted: Windows PowerShell 5.1 splits an unquoted
# -Dname.with.dots=value argument at the first dot when it passes it to a program.
$testJvmArgs = @(
    '-ea',
    '-Xmx1g',
    # Arrow needs java.nio opened, and netty's Unsafe buffers kept on (io.deephaven.java-open-nio, java-netty-unsafe)
    '--add-opens', 'java.base/java.nio=ALL-UNNAMED',
    '-Dio.netty.noUnsafe=false',
    # As the Gradle task: the client-side engine gets a user's default configuration, and netty reports every leak
    '-DConfiguration.rootFile=dh-defaults.prop',
    '-Dio.netty.leakDetection.level=paranoid',
    '-Ddh.host=127.0.0.1',
    "-Ddh.port=$Port"
)
$launcherArgs = @(
    'execute',
    '--select-package', 'io.deephaven.client.integration',
    '--exclude-classname', '.*\.(TlsTest|VmOptionsFileTest|ExamplesSmokeTest)',
    '--reports-dir', $Results,
    '--details', 'tree',
    '--disable-banner'
)

$failed = @()
$server = $null
$log = Join-Path $Build 'java_client_tests.log'
try {
    $server = Start-DeephavenServer $python $Port $ServerJvmArgs $Work $Build
    Write-Host '=== java_client_tests'
    Push-Location $Work
    # The tests log to stderr. Windows PowerShell 5.1 turns redirected stderr into errors, which 'Stop' would make
    # fatal, so the exit code alone decides the result.
    $ErrorActionPreference = 'Continue'
    try {
        & $java @testJvmArgs -cp "$lib\*" org.junit.platform.console.ConsoleLauncher @launcherArgs 2>&1 |
            Tee-Object -FilePath $log | Out-Host
        # The console launcher exits 1 when a test fails, and 2 when it finds no tests
        if ($LASTEXITCODE -ne 0) { $failed += 'java_client_tests' }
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

$summary = Join-Path $Build 'java_client_tests_summary.txt'
$lines = @(Get-JUnitSummary $Results)
Set-Content -Path $summary -Value $lines -Encoding utf8
$lines | Out-Host

$title = "Java client on Windows (server on Python $PythonVersion, $Dependencies dependencies)"
Publish-CheckReport $title @('server', 'java_client_tests') $failed $summary -ReportPattern '.'
if ($failed.Count -gt 0) {
    Write-Host "Failed: $($failed -join ', ')"
    exit 1
}
