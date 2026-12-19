param([switch]$Verify)
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
function Invoke-LabDocker {
    docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker exit code $LASTEXITCODE" }
}
$lab = $PSScriptRoot
$jobs = (Resolve-Path ../jobs).Path
$spark = 'apache/spark:3.5.5-python3'
$python = 'python:3.12-slim'
$base = @('run','--rm','--user','0:0','-v',"${lab}:/lab",'-v',"${jobs}:/app/jobs:ro",
          '-e','PYTHONPATH=/app:/lab','-e','SPARK_LOCAL_IP=127.0.0.1')
$submit = @($spark,'/opt/spark/bin/spark-submit','--master','local[4]','--driver-memory','3g')
New-Item -ItemType Directory -Force tools,results | Out-Null
if (!(Test-Path tools/iceberg.jar)) {
    $artifact = 'iceberg-spark-runtime-3.5_2.12'
    Invoke-WebRequest "https://repo.maven.apache.org/maven2/org/apache/iceberg/$artifact/1.9.2/$artifact-1.9.2.jar" -OutFile tools/iceberg.jar
}
if ((Get-FileHash tools/iceberg.jar).Hash -ne 'C40AE0A8E2673BB5C01951B7D15AAE2224A534F8331F4274CE2082776116A044') { throw 'Check Iceberg jar' }
if (!(Test-Path tools/lib/pyiceberg)) {
    Invoke-LabDocker run --rm -v "${lab}:/lab" $python pip install --no-cache-dir -t /lab/tools/lib 'pyiceberg[sql-sqlite]==0.10.0'
}
if (!$Verify) {
    if (Test-Path tools/warehouse) { throw 'Use a fresh tools directory or run with -Verify' }
    $inputFile = (Resolve-Path ../it_vacancies_2024.csv).Path
    Expand-Archive hw3.zip tools -Force
    Invoke-LabDocker @base -v "${inputFile}:/input.csv:ro" @submit --jars /lab/tools/iceberg.jar /lab/main.py prepare gold
    Invoke-LabDocker run --rm -v "${lab}:/lab" -e PYTHONPATH=/lab/tools/lib $python python /lab/catalogue.py
}
$check = "tools/verify_$([guid]::NewGuid().ToString('N'))"
Expand-Archive iceberg.zip $check
$folder = (Resolve-Path $check).Path
Invoke-LabDocker run --rm -v "${lab}:/lab:ro" -v "${folder}:/lab/tools" -e PYTHONPATH=/libcheck -v "${lab}/tools/lib:/libcheck:ro" $python python /lab/catalogue.py --verify
Invoke-LabDocker @base -v "${folder}:/lab/tools:ro" -v "${lab}/tools/iceberg.jar:/opt/spark/jars/iceberg.jar:ro" @submit /lab/readback.py

