# ДЗ 4. Отказоустойчивый координатор на Apache ZooKeeper

Ансамбль из трёх серверов ZooKeeper и две копии координатора, который считает пары навыков из ДЗ 3.

## Запуск

Нужны Docker Desktop, Python из `.venv` проекта и файл `it_vacancies_2024.csv` в корне репозитория. RustFS не нужен.

Windows, всё сразу: `run_all.cmd`.

По шагам из папки `lab4_zookeeper`:

```powershell
..\.venv\Scripts\activate
pip install -r requirements.txt
python ensemble_check.py
python experiment.py --fencing 0
python experiment.py --fencing 1
python make_report.py
```

Остановить ансамбль: `docker compose down`. Вместе с данными: `docker compose down -v`.

## Файлы

| Файл | Назначение |
|---|---|
| `compose.yaml`, `conf/zoo*/zoo.cfg` | ансамбль и конфигурации серверов |
| `ensemble_check.py` | этап 2: роли, потеря одного и двух серверов, эфемерный узел |
| `coordinator.py` | координатор: выборы, чекпоинт, публикация, проверка эпохи при `FENCING=1` |
| `experiment.py` | этапы 3 и 4: запуск двух копий, пауза лидера, замер, сверка с ДЗ 3 |
| `control_dz3.json` | контрольная строка и SHA256 файлов редьюсеров из ДЗ 3 |
| `make_report.py`, `report_template.md` | сборка `REPORT.md` из журналов |
| `logs`, `outputs` | журналы запусков и выводы команд |

## Эфемерный узел вручную

Первое окно:

```powershell
docker compose exec zoo2 zkCli.sh -server zoo2:2182
```

Второе окно:

```powershell
docker compose exec zoo1 zkCli.sh -server zoo1:2181
create -e /demo hello
```

В первом окне выполнить `get -s /demo`, закрыть второе командой `quit` и повторить `get -s /demo`. Если закрыть окно крестиком, узел исчезнет после тайм-аута сессии, до 30 секунд.

## Координатор вручную

```powershell
$env:FENCING = "1"
python coordinator.py --name A --run manual-1
```

Во втором окне та же команда с `--name B`.
