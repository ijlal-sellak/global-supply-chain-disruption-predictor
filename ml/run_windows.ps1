param(
    [string]$Module = 'ml.train_models',
    [string]$SparkHome = 'C:\spark',
    [string]$JavaHome = 'C:\Program Files\Java\jdk-17',
    [string]$Python = 'python',
    [string[]]$ModuleArgs = @()
)
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent $PSScriptRoot
$adapterDir = Join-Path $repo 'tmp\ml-jars'
$adapter = Join-Path $adapterDir 'hadoop-bare-naked-local-fs-0.1.0.jar'
$expectedHash = 'E0CC30FB0531EB0B59468DC0ABF5B257533D2365B5E9F45E795EDD707AA78C62'
if (!(Test-Path -LiteralPath $adapter)) {
    New-Item -ItemType Directory -Force $adapterDir | Out-Null
    Invoke-WebRequest -Uri 'https://repo.maven.apache.org/maven2/com/globalmentor/hadoop-bare-naked-local-fs/0.1.0/hadoop-bare-naked-local-fs-0.1.0.jar' -OutFile $adapter -TimeoutSec 120
}
if ((Get-FileHash -LiteralPath $adapter -Algorithm SHA256).Hash -ne $expectedHash) {
    throw 'Filesystem adapter checksum mismatch'
}
if (!(Test-Path -LiteralPath (Join-Path $SparkHome 'bin\spark-submit.cmd'))) {
    throw "Spark distribution not found at $SparkHome"
}
$py4j = Get-ChildItem -LiteralPath (Join-Path $SparkHome 'python\lib') -Filter 'py4j-*-src.zip' | Select-Object -First 1
$names = @('SPARK_HOME', 'JAVA_HOME', 'PYTHONPATH', 'PYSPARK_PYTHON', 'PYSPARK_SUBMIT_ARGS', 'PYTHONIOENCODING', 'SPARK_DIST_CLASSPATH', 'PYTEST_DISABLE_PLUGIN_AUTOLOAD')
$previous = @{}
foreach ($name in $names) { $previous[$name] = [Environment]::GetEnvironmentVariable($name, 'Process') }
Push-Location $repo
try {
    $env:SPARK_HOME = $SparkHome
    $env:JAVA_HOME = $JavaHome
    $env:PYTHONPATH = (Join-Path $SparkHome 'python') + ';' + $py4j.FullName + ';' + $repo
    $env:PYSPARK_PYTHON = (& $Python -c 'import sys; print(sys.executable)')
    $env:PYTHONIOENCODING = 'utf-8'
    $env:SPARK_DIST_CLASSPATH = $adapter
    if ($Module -eq 'pytest') { $env:PYTEST_DISABLE_PLUGIN_AUTOLOAD = '1' }
    $env:PYSPARK_SUBMIT_ARGS = '--master local[2] --driver-memory 2g --conf spark.hadoop.fs.file.impl=com.globalmentor.apache.hadoop.fs.BareLocalFileSystem pyspark-shell'
    # Windows PowerShell 5 converts redirected native stderr into ErrorRecords.
    # Spark startup warnings must not terminate a successful native process.
    # The native exit code below still determines success or failure.
    $ErrorActionPreference = 'Continue'
    & $Python -m $Module @ModuleArgs
    $runExit = $LASTEXITCODE
} finally {
    foreach ($name in $names) { [Environment]::SetEnvironmentVariable($name, $previous[$name], 'Process') }
    Pop-Location
}
exit $runExit
