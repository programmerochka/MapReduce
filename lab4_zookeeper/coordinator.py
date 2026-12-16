import argparse
import hashlib
import json
import multiprocessing
import os
import shutil
import sys
import time
from datetime import datetime
from pathlib import Path

LAB = Path(__file__).resolve().parent
sys.path.insert(0, str(LAB.parent))

from kazoo.client import KazooClient
from kazoo.exceptions import (
    BadVersionError,
    ConnectionLoss,
    NodeExistsError,
    OperationTimeoutError,
    SessionExpiredError,
)

from step_mapreduce import (
    REDUCERS,
    SPLIT,
    describe_source,
    map_task,
    read_result,
    reduce_task,
    validate_csv,
)

HOSTS = "127.0.0.1:2181,127.0.0.1:2182,127.0.0.1:2183"
SESSION_TIMEOUT = 10.0
K = 2
MIN_SALARIES = 30
CONNECTION_ERRORS = (ConnectionLoss, SessionExpiredError, OperationTimeoutError)


class Journal:
    def __init__(self, path, name):
        self.path = path
        self.name = name

    def write(self, text):
        stamp = datetime.now().isoformat(sep=" ", timespec="milliseconds")
        line = f"{stamp} [{self.name}] {text}"
        with open(self.path, "a", encoding="utf-8", newline="\n") as stream:
            stream.write(line + "\n")
        print(line, flush=True)


def save_json(path, value):
    temporary = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(temporary, path)


def load_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def control_line(summary):
    return (
        f"K={K}: стеков {summary['stacks']:,}, "
        f"вхождений вакансий {summary['vacancy_occurrences']:,}, "
        f"зарплат {summary['salary_occurrences']:,}, "
        f"сумма медиан {summary['median_sum']:,.1f}"
    )


def compute_block(job):
    index, source, start, end, maps, checkpoint, name, epoch = job
    marker = Path(checkpoint, f"block-{index:04d}.json")
    if marker.exists():
        return index, False
    task = (index, source, start, end, K, maps, True, -1, False, None)
    records, size, emitted = map_task(task)
    if marker.exists():
        return index, False
    save_json(marker, {
        "block": index,
        "epoch": epoch,
        "author": name,
        "records": records,
        "bytes": size,
        "emitted": emitted,
        "folder": Path(maps).name,
    })
    return index, True


class Coordinator:
    def __init__(self, args):
        self.name = args.name
        self.run = args.run
        self.source = args.source
        self.workers = args.workers
        self.fencing = os.environ.get("FENCING", "0") == "1"
        self.work = LAB / "work" / args.run
        self.checkpoint = self.work / "checkpoint"
        self.checkpoint.mkdir(parents=True, exist_ok=True)
        (LAB / "logs").mkdir(exist_ok=True)
        self.journal = Journal(LAB / "logs" / f"{args.run}-coordinator-{args.name}.log", args.name)
        self.base = f"/lab4/{args.run}"
        self.epoch = None
        self.zk = KazooClient(hosts=args.hosts, timeout=SESSION_TIMEOUT)
        self.zk.add_listener(self.on_state)

    def on_state(self, state):
        names = {
            "CONNECTED": "соединение с ZooKeeper установлено",
            "SUSPENDED": "соединение с ZooKeeper прервано",
            "LOST": "сессия ZooKeeper потеряна, лидерство утрачено",
        }
        self.journal.write(names.get(state, state))

    def wait_connection(self):
        while not self.zk.connected:
            time.sleep(0.1)

    def start(self):
        mode = "включена" if self.fencing else "выключена"
        self.journal.write(f"запуск {self.run}, тайм-аут сессии {SESSION_TIMEOUT:.0f} с, защита по эпохе {mode}")
        self.zk.start(timeout=30)
        for node in ("epoch", "result"):
            try:
                self.zk.create(f"{self.base}/{node}", b"", makepath=True)
            except NodeExistsError:
                pass
        election = self.zk.Election(f"{self.base}/election", self.name)
        leaders = election.contenders()
        if leaders:
            self.journal.write(f"в резерве, текущий лидер {leaders[0]}")
        election.run(self.lead)
        self.zk.remove_listener(self.on_state)
        self.zk.stop()
        self.zk.close()
        self.journal.write("завершение")

    def lead(self):
        self.epoch = self.zk.set(f"{self.base}/epoch", self.name.encode()).version
        self.journal.write(f"стал лидером, эпоха {self.epoch}")
        if self.zk.get(f"{self.base}/result")[0]:
            self.journal.write("результат уже опубликован, расчёт не нужен")
            return
        summary, folder = self.calculate()
        self.publish(summary, folder)

    def prepare_plan(self):
        path = self.work / "plan.json"
        source = describe_source(self.source)
        if path.exists():
            plan = load_json(path)
            if plan["source"] != source:
                raise RuntimeError("Исходные данные изменились после создания чекпоинта")
            self.journal.write(f"проверка CSV взята из чекпоинта: {plan['rows']} записей")
            return plan
        rows, _ = validate_csv(source)
        size = source["size"]
        blocks = [[start, min(start + SPLIT, size)] for start in range(0, size, SPLIT)]
        plan = {"source": source, "rows": rows, "blocks": blocks}
        save_json(path, plan)
        self.journal.write(f"CSV проверен: {rows} записей, блоков {len(blocks)}")
        return plan

    def calculate(self):
        plan = self.prepare_plan()
        total = len(plan["blocks"])
        ready = {int(path.stem[6:]) for path in self.checkpoint.glob("block-*.json")}
        if ready:
            self.journal.write(
                f"продолжаю с чекпоинта: готово {len(ready)} из {total} блоков, осталось {total - len(ready)}"
            )
        else:
            self.journal.write(f"чекпоинт пуст, начинаю с блока 0 из {total}")

        label = f"epoch-{self.epoch}-{self.name}"
        maps = self.work / f"map-{label}"
        maps.mkdir(exist_ok=True)
        jobs = [
            (index, plan["source"], start, end, str(maps), str(self.checkpoint), self.name, self.epoch)
            for index, (start, end) in enumerate(plan["blocks"])
            if index not in ready
        ]
        with multiprocessing.get_context("spawn").Pool(self.workers) as pool:
            for index, computed in pool.imap_unordered(compute_block, jobs):
                state = "посчитан и сохранён в чекпоинт" if computed else "уже есть в чекпоинте"
                self.journal.write(f"блок {index} {state}")
            markers = [load_json(path) for path in sorted(self.checkpoint.glob("block-*.json"))]
            if len(markers) != total:
                raise RuntimeError("В чекпоинте не хватает блоков")
            result = self.work / f"reduce-{label}"
            result.mkdir(exist_ok=True)
            for marker in markers:
                for reducer in range(REDUCERS):
                    part = f"map-{marker['block']:04d}-r{reducer:02d}"
                    shutil.copyfile(self.work / marker["folder"] / part, result / part)
            pool.map(reduce_task, [
                (reducer, str(result), MIN_SALARIES, False, None) for reducer in range(REDUCERS)
            ], chunksize=1)
        (result / "_SUCCESS").touch()
        summary, _ = read_result(result)
        if summary["vacancy_occurrences"] != sum(marker["emitted"] for marker in markers):
            raise RuntimeError("Число записей Map и Reduce не совпало")
        summary["shuffle_bytes"] = sum(marker["bytes"] for marker in markers)
        authors = {}
        for marker in markers:
            authors[marker["author"]] = authors.get(marker["author"], 0) + 1
        shares = ", ".join(f"{name} {count}" for name, count in sorted(authors.items()))
        self.journal.write(f"расчёт закончен, блоков по авторам: {shares}")
        self.journal.write(control_line(summary))
        return summary, result

    def publish(self, summary, folder):
        node = f"{self.base}/result"
        hashes = [
            hashlib.sha256((folder / f"part-{reducer:05d}").read_bytes()).hexdigest()
            for reducer in range(REDUCERS)
        ]
        pointer = {
            "author": self.name,
            "epoch": self.epoch,
            "folder": folder.name,
            "control": control_line(summary),
            "shuffle_bytes": summary["shuffle_bytes"],
            "parts_sha256": hashes,
        }
        data = json.dumps(pointer, ensure_ascii=False).encode("utf-8")
        while True:
            self.wait_connection()
            try:
                version = self.write_pointer(node, data)
                break
            except BadVersionError:
                current = self.zk.get(f"{self.base}/epoch")[1].version
                self.journal.write(
                    f"запись отклонена: BadVersionError, моя эпоха {self.epoch}, текущая эпоха {current}"
                )
                return
            except CONNECTION_ERRORS as error:
                self.journal.write(f"запись не подтверждена: {type(error).__name__}, повторяю после подключения")
                time.sleep(0.5)
                self.wait_connection()
                stored, stat = self.zk.retry(self.zk.get, node)
                if stored == data:
                    version = stat.version
                    break
        self.journal.write(f"записал результат: эпоха {self.epoch}, версия указателя {version}")

    def write_pointer(self, node, data):
        if not self.fencing:
            return self.zk.set(node, data).version
        transaction = self.zk.transaction()
        transaction.check(f"{self.base}/epoch", self.epoch)
        transaction.set_data(node, data)
        answers = transaction.commit()
        for answer in answers:
            if isinstance(answer, BadVersionError):
                raise answer
        for answer in answers:
            if isinstance(answer, Exception):
                raise answer
        return answers[1].version


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser()
    parser.add_argument("--name", required=True)
    parser.add_argument("--run", required=True)
    parser.add_argument("--source", default=str(LAB.parent / "it_vacancies_2024.csv"))
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--hosts", default=HOSTS)
    Coordinator(parser.parse_args()).start()


if __name__ == "__main__":
    multiprocessing.freeze_support()
    main()
