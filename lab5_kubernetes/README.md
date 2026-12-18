# ДЗ 5. Kubernetes, YARN и Mesos

Рабочий запуск 18 декабря 2026 года выполнен в локальном кластере kind. `REPORT.pdf` содержит реальные скриншоты, числа и ответы. Исходный CSV и ключи RustFS не включены в репозиторий.

## Воспроизведение

Нужны Docker Desktop, `kind`, `kubectl` и Python с `boto3`. Команды выполняются из корня проекта.

```powershell
kind create cluster --name vacancies-lab5
docker build -f lab5_kubernetes/Dockerfile -t vacancies-lab5:latest .
kind load docker-image vacancies-lab5:latest --name vacancies-lab5
kubectl create namespace vacancies-lab5
```

Создать два уникальных текстовых файла `lab5_kubernetes/tools/access-key` и `lab5_kubernetes/tools/secret-key` без перевода строки. Каталог `tools` исключён из Git. Затем создать Secret и RustFS:

```powershell
kubectl -n vacancies-lab5 create secret generic s3-credentials --from-file=access-key=lab5_kubernetes/tools/access-key --from-file=secret-key=lab5_kubernetes/tools/secret-key
kubectl apply -f lab5_kubernetes/k8s/00-base.yaml
kubectl -n vacancies-lab5 rollout status deployment/rustfs
```

В отдельном терминале выполнить `kubectl -n vacancies-lab5 port-forward svc/rustfs 19000:9000`. В первом терминале загрузить исходный файл ДЗ 3 и выполнить расчёт:

```powershell
python lab5_kubernetes/upload_dataset.py
kubectl apply -f lab5_kubernetes/k8s/10-map.yaml
kubectl -n vacancies-lab5 wait --for=condition=complete job/pairs-map --timeout=10m
kubectl apply -f lab5_kubernetes/k8s/20-reduce.yaml
kubectl -n vacancies-lab5 wait --for=condition=complete job/pairs-reduce --timeout=10m
python lab5_kubernetes/verify.py
```

`verify.py` сверяет SHA256 каждого из 8 файлов результата с `lab4_zookeeper/control_dz3.json`, а при наличии локальных файлов ДЗ 4 также сравнивает байты. Контрольные итоги и топ 10 сохранены в `results/verification.json`.

## Опыты с ресурсами

Манифест `30-oom.yaml` запускает mapper с пределом 64 МиБ, что привело к `OOMKilled`. Максимальный пик успешной основной серии, считанный из `memory.peak` cgroup, равен 251 588 608 байт. Манифест `31-tuned.yaml` подтверждает успех при пределе 384 МиБ. Основной манифест `10-map.yaml` после опыта обновлён до 384 МиБ.

Для воспроизведения ожидания CPU и вытеснения применять манифесты по порядку, дожидаясь готовности `cpu-holder` до создания `cpu-waiter`:

```powershell
kubectl apply -f lab5_kubernetes/k8s/40-priorities.yaml
kubectl apply -f lab5_kubernetes/k8s/41-holder.yaml
kubectl -n vacancies-lab5 wait --for=condition=Ready pod/cpu-holder
kubectl apply -f lab5_kubernetes/k8s/42-waiter.yaml
kubectl -n vacancies-lab5 describe pod cpu-waiter
kubectl apply -f lab5_kubernetes/k8s/43-high.yaml
kubectl -n vacancies-lab5 get events --field-selector reason=Preempted
kubectl apply -f lab5_kubernetes/k8s/50-quota.yaml
kubectl -n vacancies-lab5-quota describe job over-quota
```

Числа запросов 16 и 5 CPU подобраны для узла с 20 доступными CPU. На другом компьютере их нужно скорректировать по `kubectl describe node`. Событие ResourceQuota видно в `describe job`, потому что Job создаётся, но Pod отклоняется. Опыты с приоритетами и квотой запускались после основного расчёта.

Журналы находятся в `logs`, снимки экрана в `screenshots`, исходники манифестов в `k8s`. Пересборка PDF: `python lab5_kubernetes/make_report.py`.
