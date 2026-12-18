$ErrorActionPreference = 'Stop'
$folder = Join-Path $PSScriptRoot 'logs'
New-Item -ItemType Directory -Force $folder | Out-Null
kubectl cluster-info | Out-File -Encoding utf8 (Join-Path $folder 'cluster.txt')
kubectl get nodes -o wide | Out-File -Append -Encoding utf8 (Join-Path $folder 'cluster.txt')
kubectl -n vacancies-lab5 get jobs,pods,pvc,svc -o wide | Out-File -Append -Encoding utf8 (Join-Path $folder 'cluster.txt')
kubectl -n vacancies-lab5 logs job/pairs-map --all-pods=true --max-log-requests=20 | Out-File -Encoding utf8 (Join-Path $folder 'map.txt')
kubectl -n vacancies-lab5 logs job/pairs-reduce --all-pods=true --max-log-requests=20 | Out-File -Encoding utf8 (Join-Path $folder 'reduce.txt')
kubectl -n vacancies-lab5 describe pod -l job-name=pairs-map-oom | Out-File -Encoding utf8 (Join-Path $folder 'oom.txt')
kubectl -n vacancies-lab5 describe job pairs-map-tuned | Out-File -Encoding utf8 (Join-Path $folder 'tuned.txt')
kubectl -n vacancies-lab5 logs job/pairs-map-tuned | Out-File -Append -Encoding utf8 (Join-Path $folder 'tuned.txt')
kubectl -n vacancies-lab5 describe pod cpu-waiter | Out-File -Encoding utf8 (Join-Path $folder 'scheduling.txt')
kubectl -n vacancies-lab5 get events --field-selector reason=Preempted | Out-File -Append -Encoding utf8 (Join-Path $folder 'scheduling.txt')
kubectl -n vacancies-lab5 get events --field-selector reason=FailedScheduling | Out-File -Append -Encoding utf8 (Join-Path $folder 'scheduling.txt')
kubectl -n vacancies-lab5-quota describe resourcequota compute-budget | Out-File -Encoding utf8 (Join-Path $folder 'quota.txt')
kubectl -n vacancies-lab5-quota describe job over-quota | Out-File -Append -Encoding utf8 (Join-Path $folder 'quota.txt')
Write-Host "Saved logs to $folder"
