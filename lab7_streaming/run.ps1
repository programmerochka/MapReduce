# PowerShell 7, Docker Desktop. Run in a fresh checkout.
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
function Invoke-StreamDocker {
    docker compose @args
    if ($LASTEXITCODE -ne 0) { throw "Docker returned $LASTEXITCODE" }
}
function Save-GroupState($Label, $Group='grade-1c') {
    docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group $Group > "logs/$Label.txt" 2>&1
    if ($LASTEXITCODE -ne 0) {throw "Cannot read group $Group"}
}
New-Item -ItemType Directory -Force tools,logs,results | Out-Null
if (!(Test-Path ../lab6_iceberg/tools/catalog.sqlite)) {
    Expand-Archive ../lab6_iceberg/iceberg.zip ../lab6_iceberg/tools
}
if (!(Test-Path ../lab6_iceberg/tools/warehouse/hh/bronze/metadata)) {
    if (!(Test-Path tools/it_vacancies_2024.csv)) {
        Copy-Item ../it_vacancies_2024.csv tools/
    }
}
if (Test-Path ../lab6_iceberg/tools/warehouse/hh/answers) {
    throw 'Existing Iceberg answers detected. Use a fresh copy or follow README for verification.'
}
Invoke-StreamDocker build worker
Invoke-StreamDocker up -d --wait kafka
foreach ($topic in 'vacancies','answers') {
    Invoke-StreamDocker exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic $topic --partitions 1 --replication-factor 1
}
Invoke-StreamDocker exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe > logs/topics.txt
Invoke-StreamDocker run --rm --no-deps worker python storage.py
$job = Start-Job -ArgumentList $PSScriptRoot -ScriptBlock {
    param($folder)
    Set-Location $folder
    docker compose run --rm --no-deps worker python experiment.py *> logs/experiment.txt
    if ($LASTEXITCODE -ne 0) { throw 'See logs/experiment.txt' }
}
$captured = @{}
while ($job.State -eq 'Running') {
    if (Test-Path logs/experiment.txt) {
        $text = Get-Content logs/experiment.txt -Raw
        foreach ($stage in 'running','pause','resumed') {
            if ($text -match "'phase': '$stage'" -and !$captured[$stage]) {
                $label = if ($stage -eq 'pause') {'stopped'} else {$stage}
                Save-GroupState $label
                $captured[$stage]=$true
            }
        }
    }
    Start-Sleep -Seconds 3
}
Receive-Job $job -Wait -AutoRemoveJob
Save-GroupState finished
Save-GroupState sink_group iceberg-1c
Invoke-StreamDocker run --rm --no-deps worker python verify.py > logs/verification.txt
Get-Content logs/verification.txt
