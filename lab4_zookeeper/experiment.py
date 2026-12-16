import argparse
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

import psutil
from kazoo.client import KazooClient

from coordinator import HOSTS, SESSION_TIMEOUT, Journal, load_json, save_json

LAB = Path(__file__).resolve().parent


def now():
    return datetime.now()


def find_line(path, pattern):
    if not path.exists():
        return None
    for line in path.read_text(encoding="utf-8").splitlines():
        if re.search(pattern, line):
            return line
    return None


def line_time(line):
    return datetime.fromisoformat(line[:23])


def wait_for(condition, seconds, description, processes=()):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        value = condition()
        if value:
            return value
        for process in processes:
            if process.poll() not in (None, 0):
                raise RuntimeError(f"Координатор завершился с ошибкой, ожидалось: {description}")
        time.sleep(0.02)
    raise TimeoutError(f"Не дождались: {description}")


def process_tree(pid):
    parent = psutil.Process(pid)
    return [parent] + parent.children(recursive=True)


def suspend_tree(pid):
    stopped = {}
    while True:
        fresh = [process for process in process_tree(pid) if process.pid not in stopped]
        if not fresh:
            return list(stopped.values())
        for process in fresh:
            try:
                process.suspend()
            except psutil.NoSuchProcess:
                pass
            stopped[process.pid] = process


def resume_tree(processes):
    for process in reversed(processes):
        try:
            process.resume()
        except psutil.NoSuchProcess:
            pass


def kill_tree(process):
    if process.poll() is not None:
        return
    try:
        members = process_tree(process.pid)
    except psutil.NoSuchProcess:
        return
    for member in reversed(members):
        try:
            member.kill()
        except psutil.NoSuchProcess:
            pass


def start_coordinator(name, run, args):
    command = [
        sys.executable, "-X", "utf8", str(LAB / "coordinator.py"),
        "--name", name, "--run", run, "--source", args.source,
        "--workers", str(args.workers), "--hosts", args.hosts,
    ]
    return subprocess.Popen(command, env=dict(os.environ, FENCING=str(args.fencing)))


def read_pointer(hosts, run):
    client = KazooClient(hosts=hosts, timeout=SESSION_TIMEOUT)
    client.start(timeout=30)
    try:
        data, stat = client.get(f"/lab4/{run}/result")
        epoch = client.get(f"/lab4/{run}/epoch")[1].version
        return json.loads(data.decode("utf-8")), stat.version, epoch
    finally:
        client.stop()
        client.close()


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser()
    parser.add_argument("--fencing", type=int, choices=[0, 1], required=True)
    parser.add_argument("--source", default=str(LAB.parent / "it_vacancies_2024.csv"))
    parser.add_argument("--control", default=str(LAB / "control_dz3.json"))
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--hosts", default=HOSTS)
    parser.add_argument("--pause-after", type=int, default=4)
    parser.add_argument("--pause-seconds", type=float, default=40)
    args = parser.parse_args()
    if not Path(args.source).exists() and not args.source.startswith("s3://"):
        parser.error(f"Нет файла {args.source}")

    mode = "fencing" if args.fencing else "no-fencing"
    run = f"{now():%Y%m%d-%H%M%S}-{mode}"
    logs = LAB / "logs"
    logs.mkdir(exist_ok=True)
    journal = Journal(logs / f"{run}-experiment.log", "опыт")
    log_a = logs / f"{run}-coordinator-A.log"
    log_b = logs / f"{run}-coordinator-B.log"
    checkpoint = LAB / "work" / run / "checkpoint"
    control = load_json(args.control)

    started = []
    frozen = []
    try:
        journal.write(f"запуск {run}, FENCING={args.fencing}")
        leader = start_coordinator("A", run, args)
        started.append(leader)
        wait_for(lambda: find_line(log_a, "стал лидером"), 60, "A стал лидером", started)
        standby = start_coordinator("B", run, args)
        started.append(standby)
        wait_for(lambda: find_line(log_b, "в резерве"), 60, "B в резерве", started)

        wait_for(
            lambda: len(list(checkpoint.glob("block-*.json"))) >= args.pause_after,
            600, "блоки в чекпоинте", started,
        )
        paused_at = now()
        frozen = suspend_tree(leader.pid)
        saved = len(list(checkpoint.glob("block-*.json")))
        if find_line(log_a, "расчёт закончен"):
            raise RuntimeError("Лидер успел закончить расчёт до паузы, уменьшите --pause-after")
        journal.write(f"лидер A приостановлен, процессов {len(frozen)}, блоков в чекпоинте {saved}")

        line = wait_for(lambda: find_line(log_b, "стал лидером"), 90, "B стал лидером", [standby])
        failover = (line_time(line) - paused_at).total_seconds()
        journal.write(f"B стал лидером через {failover:.2f} с после приостановки A")
        wait_for(lambda: find_line(log_b, "записал результат"), 900, "B записал результат", [standby])
        journal.write("B записал результат, A всё ещё приостановлен")
        before = read_pointer(args.hosts, run)
        journal.write(f"указатель до возобновления A: автор {before[0]['author']}, версия {before[1]}")
        left = args.pause_seconds - (now() - paused_at).total_seconds()
        if left > 0:
            time.sleep(left)

        resume_tree(frozen)
        frozen = []
        pause = (now() - paused_at).total_seconds()
        journal.write(f"лидер A возобновлён после паузы {pause:.1f} с")
        outcome = wait_for(
            lambda: find_line(log_a, "записал результат|запись отклонена"), 900, "итог записи A", [leader]
        )
        for process in started:
            process.wait(timeout=60)

        pointer, version, epoch = read_pointer(args.hosts, run)
        line_a = find_line(log_a, "] K=2")
        line_b = find_line(log_b, "] K=2")
        values = [line.split("] ", 1)[1] for line in (line_a, line_b)]
        same_line = all(value == control["control"] for value in values)
        same_parts = (
            pointer["parts_sha256"] == control["parts_sha256"]
            and before[0]["parts_sha256"] == control["parts_sha256"]
        )
        same_shuffle = pointer["shuffle_bytes"] == control["shuffle_bytes"]
        journal.write(f"указатель в конце: автор {pointer['author']}, эпоха {pointer['epoch']}, версия {version}")
        journal.write(f"контрольная строка A: {values[0]}")
        journal.write(f"контрольная строка B: {values[1]}")
        journal.write(f"контрольная строка ДЗ 3: {control['control']}")
        journal.write(f"контрольная строка совпала с ДЗ 3: {'да' if same_line else 'НЕТ'}")
        journal.write(f"все 8 файлов редьюсеров совпали с ДЗ 3 по SHA256: {'да' if same_parts else 'НЕТ'}")

        rejected = "BadVersionError" in outcome
        expected = (
            (rejected and pointer["author"] == "B" and version == 1) if args.fencing
            else (not rejected and pointer["author"] == "A" and version == 2)
        )
        passed = expected and same_line and same_parts and same_shuffle
        save_json(logs / f"{run}-summary.json", {
            "run": run,
            "fencing": bool(args.fencing),
            "paused_at": paused_at.isoformat(timespec="milliseconds"),
            "failover_seconds": round(failover, 2),
            "pause_seconds": round(pause, 1),
            "blocks_saved_before_pause": saved,
            "pointer_before_resume": {"author": before[0]["author"], "version": before[1]},
            "pointer": {"author": pointer["author"], "epoch": pointer["epoch"], "version": version},
            "current_epoch": epoch,
            "control_a": values[0],
            "control_b": values[1],
            "control_matches_dz3": same_line,
            "parts_match_dz3": same_parts,
            "shuffle_matches_dz3": same_shuffle,
            "old_leader_rejected": rejected,
            "passed": passed,
        })
        journal.write("опыт пройден" if passed else "ОПЫТ НЕ ПРОЙДЕН, смотрите журнал выше")
        return 0 if passed else 1
    finally:
        resume_tree(frozen)
        for process in started:
            kill_tree(process)


if __name__ == "__main__":
    raise SystemExit(main())
