#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

<#
.SYNOPSIS
Runs the Python server or embedded-server tests on Windows, in the active venv.

.DESCRIPTION
The Windows counterpart of run-tests-venv.sh. The tests run on the venv's Python, with its deephaven-core,
deephaven-server and pydeephaven.
- server: runs py/server/tests. test_helper starts the JVM in the test process, on the venv's deephaven-server jars.
  By default it runs every test module except the Kafka and database ones, which need the Redpanda and Postgres
  containers the Linux CI starts.
- embedded-server: runs py/embedded-server/tests, which start real servers from the venv's deephaven-server.

The venv also needs .github/py-test-matrix/requirements-test-server.txt. The script warns about missing packages and
never changes the venv. The JUnit XML reports go to py/<suite>/build/test-results/test-venv/<version>/.

.EXAMPLE
.github\py-test-matrix\run-tests-venv.ps1 server

.EXAMPLE
.github\py-test-matrix\run-tests-venv.ps1 server tests.test_time tests.test_udf_return
#>
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet('server', 'embedded-server')]
    [string] $Suite,

    # Optional unittest names, for example tests.test_csv. Default: all of the suite's tests that can run here.
    [Parameter(Position = 1, ValueFromRemainingArguments = $true)]
    [string[]] $Tests = @()
)

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'

$Root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$SuiteDir = Join-Path $Root "py\$Suite"
$Doc = '.github\py-test-matrix\README.md'
# Test modules that need the services the Linux CI runs in containers
$ServiceTests = @('tests.test_kafka_consumer', 'tests.test_kafka_producer', 'tests.test_dbc')

if (-not $env:VIRTUAL_ENV -or -not (Test-Path (Join-Path $env:VIRTUAL_ENV 'Scripts\python.exe'))) {
    throw "Activate a venv first. See $Doc."
}
$Python = Join-Path $env:VIRTUAL_ENV 'Scripts\python.exe'
# The install command for the hints below. A venv made by uv has no pip.
$PipInstall = if (Test-Path (Join-Path $env:VIRTUAL_ENV 'Scripts\pip.exe')) { 'pip install' } else { 'uv pip install' }

# Runs the venv's Python and returns its output, failing if Python fails. The Python code must not contain double
# quotes, which Windows PowerShell 5.1 doesn't pass to native programs intact.
function Get-PythonOutput([string] $Code) {
    $output = & $Python -c $Code
    if ($LASTEXITCODE -ne 0) {
        throw "Python failed: $Code"
    }
    return ($output | Out-String).Trim()
}

# Look the packages up without importing them. Importing deephaven needs a running JVM.
& $Python -c "import importlib.util, sys; sys.exit(not all(importlib.util.find_spec(m) for m in ('deephaven', 'deephaven_server', 'pydeephaven')))"
if ($LASTEXITCODE -ne 0) {
    throw "The venv $env:VIRTUAL_ENV needs deephaven-core, deephaven-server and pydeephaven. See $Doc."
}

# The venv's Python version, with a t suffix for a free-threaded build. It names the build and report folders.
$PyLabel = Get-PythonOutput "import sys, sysconfig; print('%d.%d' % sys.version_info[:2] + ('t' if sysconfig.get_config_var('Py_GIL_DISABLED') else ''))"
$Build = Join-Path $SuiteDir "build\test-venv\$PyLabel"
$Work = Join-Path $Build 'work'
$Results = Join-Path $SuiteDir "build\test-results\test-venv\$PyLabel"
foreach ($dir in @($Build, $Results)) {
    if (Test-Path $dir) {
        Remove-Item -Recurse -Force $dir
    }
}
foreach ($dir in @('data', 'cache', 'config', 'work')) {
    New-Item -ItemType Directory -Force -Path (Join-Path $Build $dir) | Out-Null
}
New-Item -ItemType Directory -Force -Path $Results | Out-Null
& $Python -VV

# Warn about missing test dependencies. A line with an environment marker is checked only if the packaging library is
# installed to evaluate it.
$requirements = Join-Path $Root '.github\py-test-matrix\requirements-test-server.txt'
$checkRequirements = @'
import importlib.metadata, re, sys
missing = []
for line in open(sys.argv[1]):
    line = line.split('#')[0].strip()
    if not line:
        continue
    req, _, marker = line.partition(';')
    if marker.strip():
        try:
            from packaging.markers import Marker
        except ImportError:
            continue
        if not Marker(marker).evaluate():
            continue
    name = re.split(r'[\s\[<>=!~]', req.strip())[0]
    try:
        importlib.metadata.distribution(name)
    except importlib.metadata.PackageNotFoundError:
        missing.append(name)
if missing:
    print('Missing test dependencies: ' + ', '.join(missing) + '. The tests that need them will skip or fail.')
    print('To install them: ' + sys.argv[2] + ' -r ' + sys.argv[1])
'@
& $Python -c $checkRequirements $requirements $PipInstall
# The tests run under xmlrunner, the module in the unittest-xml-reporting package, which writes the JUnit XML reports.
# Without it no test can run, so stop here.
# find_spec rather than an import, so nothing goes to stderr, which Windows PowerShell 5.1 would turn into an error.
& $Python -c "import importlib.util, sys; sys.exit(importlib.util.find_spec('xmlrunner') is None)"
if ($LASTEXITCODE -ne 0) {
    throw "Stopping: the tests need unittest-xml-reporting. Run: $PipInstall unittest-xml-reporting"
}

# Deephaven's data, cache and config folders. Without them, Deephaven uses its default folders for this user.
$env:DEEPHAVEN_DATA_DIR = Join-Path $Build 'data'
$env:DEEPHAVEN_CACHE_DIR = Join-Path $Build 'cache'
$env:DEEPHAVEN_CONFIG_DIR = Join-Path $Build 'config'
if ($PyLabel.EndsWith('t')) {
    # grpcio hasn't declared free-thread support, so importing it turns the GIL back on for the rest of the run unless
    # PYTHON_GIL=0.
    $env:PYTHON_GIL = '0'
}

if ($Suite -eq 'server') {
    $jars = Get-PythonOutput "import importlib.util, os; print(os.path.join(os.path.dirname(importlib.util.find_spec('deephaven_server').origin), 'jars'))"
    if (-not (Test-Path (Join-Path $jars '*.jar'))) {
        $version = Get-PythonOutput "import importlib.metadata; print(importlib.metadata.version('deephaven-server'))"
        throw ("Found no jars in $jars. Reinstall deephaven-server: $PipInstall --force-reinstall --no-deps " +
            "py\embedded-server\build\wheel\deephaven_server-$version-py3-none-any.whl")
    }
    $env:DEEPHAVEN_PROPFILE = 'dh-defaults.prop'
    if (-not $env:DEEPHAVEN_MAXMEM) {
        $env:DEEPHAVEN_MAXMEM = '4g'
    }
    # The tests also need the test config, time zones and calendars. They are plain files in the source tree.
    $env:DEEPHAVEN_CLASSPATH = @(
        (Join-Path $Root 'props\test-configs\src\main\resources'),
        (Join-Path $Root 'Integrations\src\test\resources'),
        (Join-Path $jars '*')
    ) -join ';'
    # tests/test_time.py expects the JVM default time zone to be named "Etc/UTC", as it is in the Docker image. The
    # JVM on Windows ignores TZ, so it gets user.timezone. Python's local time on Windows comes from the C runtime,
    # which reads TZ in POSIX form only.
    $env:TZ = 'UTC0'
    $env:JAVA_TOOL_OPTIONS = ('-Duser.timezone=Etc/UTC ' + $env:JAVA_TOOL_OPTIONS).Trim()

    # Run from a fresh copy of the tests. They write files such as data_from_dh.parquet into the working directory,
    # and leftovers from an earlier run make some tests fail.
    Copy-Item -Recurse (Join-Path $SuiteDir 'tests'), (Join-Path $SuiteDir 'test_helper') $Work
    if ($Tests.Count -eq 0) {
        $testsDir = Join-Path $Work 'tests'
        $Tests = @(Get-ChildItem $testsDir -Recurse -Filter 'test_*.py' |
            ForEach-Object { 'tests.' + ($_.FullName.Substring($testsDir.Length + 1) -replace '\.py$', '' -replace '\\', '.') } |
            Where-Object { $ServiceTests -notcontains $_ } |
            Sort-Object)
        Write-Host "Running $($Tests.Count) test modules; left out, since they need services: $($ServiceTests -join ', ')"
    }
    $runArgs = @($Tests)
}
else {
    # Run from a copy outside py/embedded-server, so the venv's deephaven_server package, with its jars, is imported
    # rather than the source folder.
    Copy-Item -Recurse (Join-Path $SuiteDir 'tests') $Work
    if ($Tests.Count -gt 0) {
        $runArgs = @($Tests)
    }
    else {
        $runArgs = @('discover', '-s', 'tests')
    }
}

Push-Location $Work
try {
    & $Python -m xmlrunner @runArgs -v -o $Results
    $exitCode = $LASTEXITCODE
}
finally {
    Pop-Location
}
exit $exitCode
