import re
import sys
from pathlib import Path

from coordinator import load_json

LAB = Path(__file__).resolve().parent


def latest(fencing):
    runs = [load_json(path) for path in sorted((LAB / "logs").glob("*-summary.json"))]
    good = [run for run in runs if run["passed"] and run["fencing"] == fencing]
    if not good:
        raise SystemExit(f"Нет успешного запуска experiment.py --fencing {int(fencing)}")
    return good[-1]


def log_lines(run, names, pattern):
    lines = []
    for name in names:
        path = LAB / "logs" / f"{run['run']}-{name}.log"
        lines += [line for line in path.read_text(encoding="utf-8").splitlines() if re.search(pattern, line)]
    return "\n".join(sorted(lines))


def roles(file):
    path = LAB / "outputs" / file
    if not path.exists():
        raise SystemExit("Сначала запустите ensemble_check.py")
    found = dict.fromkeys(("zoo1", "zoo2", "zoo3"), "остановлен")
    current = None
    for line in path.read_text(encoding="utf-8").splitlines():
        match = re.match(r"> docker compose exec -T (zoo\d) zkServer.sh status", line)
        if match:
            current = match.group(1)
        elif line.startswith("> "):
            current = None
        elif current and line.startswith("Mode: "):
            found[current] = line[6:]
        elif current and line.startswith("Error contacting"):
            found[current] = "не отвечает"
    return " | ".join(found.values())


def decimal(value):
    return str(value).replace(".", ",")


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    plain, fenced = latest(False), latest(True)
    control = load_json(LAB / "control_dz3.json")["control"]
    for run in (plain, fenced):
        if run["control_b"] != control:
            raise SystemExit(f"Запуск {run['run']} сделан не на данных ДЗ 3")
    events = "стал лидером|продолжаю с чекпоинта|записал результат:|запись отклонена|приостановлен, |возобновлён"
    names = ("experiment", "coordinator-A", "coordinator-B")
    values = {
        "ROLES_START": roles("01-roles.txt"),
        "ROLES_ONE": roles("02-one-stopped.txt"),
        "ROLES_TWO": roles("03-two-stopped.txt"),
        "ROLES_BACK": roles("04-restored.txt"),
        "CONTROL": control,
    }
    for prefix, run in (("PLAIN", plain), ("FENCED", fenced)):
        values.update({
            f"{prefix}_RUN": run["run"],
            f"{prefix}_FAILOVER": decimal(run["failover_seconds"]),
            f"{prefix}_PAUSE": decimal(run["pause_seconds"]),
            f"{prefix}_SAVED": run["blocks_saved_before_pause"],
            f"{prefix}_LEFT": 13 - run["blocks_saved_before_pause"],
            f"{prefix}_AUTHOR": run["pointer"]["author"],
            f"{prefix}_EPOCH": run["pointer"]["epoch"],
            f"{prefix}_VERSION": run["pointer"]["version"],
            f"{prefix}_CONTROL": run["control_b"],
            f"{prefix}_EVENTS": log_lines(run, names, events),
        })
    text = (LAB / "report_template.md").read_text(encoding="utf-8")
    for key, value in values.items():
        text = text.replace("{{" + key + "}}", str(value))
    missing = re.findall(r"{{\w+}}", text)
    if missing:
        raise SystemExit(f"Не заполнены поля: {missing}")
    (LAB / "REPORT.md").write_text(text, encoding="utf-8", newline="\n")
    print("Отчёт собран: REPORT.md")


if __name__ == "__main__":
    main()
