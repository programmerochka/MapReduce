param([ValidateSet('results','memory','scheduling','quota')][string]$Stage='results')
$Host.UI.RawUI.WindowTitle = "Lab 5 Kubernetes | $Stage"
Set-Location (Split-Path $PSScriptRoot -Parent)
$Host.UI.RawUI.ForegroundColor = 'White'
Clear-Host
Write-Host "LAB 5  |  $Stage  |  $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')" -ForegroundColor Cyan
Write-Host "Kubernetes context: $(kubectl config current-context)" -ForegroundColor Cyan
if ($Stage -eq 'results') {
    Write-Host '> kubectl -n vacancies-lab5 get jobs,pvc,svc' -ForegroundColor Yellow
    kubectl -n vacancies-lab5 get jobs,pvc,svc
    Write-Host '> python lab5_kubernetes/verify.py  (saved verification)' -ForegroundColor Yellow
    Get-Content lab5_kubernetes/results/verification.json -TotalCount 28
}
if ($Stage -eq 'memory') {
    Write-Host '> kubectl -n vacancies-lab5 describe pod -l job-name=pairs-map-oom' -ForegroundColor Yellow
    kubectl -n vacancies-lab5 describe pod -l job-name=pairs-map-oom | Select-String 'Name:|Limits:|memory:|Reason:|Exit Code:'
    Write-Host '> kubectl -n vacancies-lab5 logs job/pairs-map-tuned' -ForegroundColor Yellow
    kubectl -n vacancies-lab5 logs job/pairs-map-tuned
    Write-Host '> kubectl -n vacancies-lab5 get jobs pairs-map-oom pairs-map-tuned' -ForegroundColor Yellow
    kubectl -n vacancies-lab5 get jobs pairs-map-oom pairs-map-tuned
}
if ($Stage -eq 'scheduling') {
    Write-Host '> kubectl -n vacancies-lab5 get events (scheduling and preemption)' -ForegroundColor Yellow
    kubectl -n vacancies-lab5 get events --sort-by=.lastTimestamp | Select-String 'cpu-waiter|cpu-holder|cpu-high' | Select-Object -Last 12
    Write-Host '> kubectl -n vacancies-lab5 get pods cpu-waiter cpu-high' -ForegroundColor Yellow
    kubectl -n vacancies-lab5 get pods cpu-waiter cpu-high
}
if ($Stage -eq 'quota') {
    Write-Host '> kubectl -n vacancies-lab5-quota describe resourcequota compute-budget' -ForegroundColor Yellow
    kubectl -n vacancies-lab5-quota describe resourcequota compute-budget
    Write-Host '> kubectl -n vacancies-lab5-quota describe job over-quota' -ForegroundColor Yellow
    kubectl -n vacancies-lab5-quota describe job over-quota | Select-String 'FailedCreate|exceeded quota' | Select-Object -Last 4
}
