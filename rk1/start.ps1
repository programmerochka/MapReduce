$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
docker image inspect rk1-pairs:local --format '{{.Id}}' 2>$null
if ($LASTEXITCODE -ne 0) {
    Get-Content Dockerfile | docker build -t rk1-pairs:local -
    if ($LASTEXITCODE -ne 0) { throw 'Build failed' }
}
$root = (Resolve-Path ..).Path
docker run --rm -it -p 127.0.0.1:4040:4040 -v "${root}/lab6_iceberg:/work/lab6_iceberg:ro" -v "${root}/jobs:/work/jobs:ro" -v "${PSScriptRoot}:/work/rk1" rk1-pairs:local --live
