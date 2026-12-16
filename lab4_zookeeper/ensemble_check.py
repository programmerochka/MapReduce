import re
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

LAB = Path(__file__).resolve().parent
OUTPUTS = LAB / "outputs"
PORTS = {"zoo1": 2181, "zoo2": 2182, "zoo3": 2183}
ROLE = re.compile(r"Mode: (leader|follower)")
NOISE = re.compile(r"^(\d{4}-\d\d-\d\d .*\[myid|WATCHER::|WatchedEvent|/.*/java$|\s*$)")


def compose(*parts, timeout=120):
    return subprocess.run(
        ["docker", "compose", *parts], cwd=LAB, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, encoding="utf-8", errors="replace", timeout=timeout,
    )


class Report:
    def __init__(self, file, title):
        self.path = OUTPUTS / file
        self.path.write_text("", encoding="utf-8")
        self.add(f"{title}\n{datetime.now():%Y-%m-%d %H:%M:%S}\n")

    def add(self, text):
        with open(self.path, "a", encoding="utf-8", newline="\n") as stream:
            stream.write(text + "\n")
        print(text, flush=True)

    def command(self, *parts):
        result = compose(*parts)
        lines = [line.rstrip() for line in result.stdout.splitlines() if not NOISE.match(line)]
        self.add("> docker compose " + " ".join(parts))
        self.add("\n".join(lines) + f"\n[код возврата {result.returncode}]\n")
        return result


def role(name):
    match = ROLE.search(compose("exec", "-T", name, "zkServer.sh", "status").stdout)
    return match.group(1) if match else None


def wait_quorum(names, seconds=90):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        roles = {name: role(name) for name in names}
        if all(roles.values()) and list(roles.values()).count("leader") == 1:
            return roles
        time.sleep(1)
    raise TimeoutError(f"Ансамбль не собрался: {roles}")


def client(name, *command, limit=None):
    prefix = ["timeout", str(limit)] if limit else []
    return ["exec", "-T", name, *prefix, "zkCli.sh", "-server", f"{name}:{PORTS[name]}", *command]


def check_roles():
    report = Report("01-roles.txt", "Роли трёх серверов")
    report.command("ps", "-a")
    for name in PORTS:
        report.command("exec", "-T", name, "cat", f"/data/{name}/myid")
        report.command("exec", "-T", name, "zkServer.sh", "status")


def check_losses(roles):
    first = next(name for name, value in roles.items() if value == "leader")
    rest = [name for name in PORTS if name != first]
    compose(*client(rest[0], "delete", "/lab4-quorum"))

    report = Report("02-one-stopped.txt", f"Остановлен один сервер, лидер {first}")
    report.command("stop", first)
    started = time.monotonic()
    roles = wait_quorum(rest)
    report.add(f"Ансамбль снова отвечает, проверка заняла {time.monotonic() - started:.1f} с\n")
    report.command("ps", "-a")
    for name in rest:
        report.command("exec", "-T", name, "zkServer.sh", "status")
    write = report.command(*client(rest[0], "create", "/lab4-quorum", "two-of-three"))
    read = report.command(*client(rest[1], "get", "/lab4-quorum"))
    if write.returncode or "two-of-three" not in read.stdout:
        raise RuntimeError("Ансамбль из двух серверов не выполнил запись")

    second, last = rest
    report = Report("03-two-stopped.txt", f"Остановлены два сервера, {first} и {second}")
    report.command("stop", second)
    time.sleep(12)
    report.command("ps", "-a")
    status = report.command("exec", "-T", last, "zkServer.sh", "status")
    read = report.command(*client(last, "get", "/lab4-quorum", limit=20))
    if ROLE.search(status.stdout) or "two-of-three" in read.stdout:
        raise RuntimeError("Один сервер продолжил обслуживать запросы")
    report.add("Запрос не выполнен: у одного сервера из трёх нет кворума\n")

    report = Report("04-restored.txt", "Оба сервера запущены снова")
    report.command("start", first, second)
    wait_quorum(PORTS)
    for name in PORTS:
        report.command("exec", "-T", name, "zkServer.sh", "status")
    report.command(*client(first, "get", "/lab4-quorum"))


def check_ephemeral():
    report = Report("05-ephemeral.txt", "Эфемерный узел")
    path = "/lab4-ephemeral"
    command = ["docker", "compose", *client("zoo1")]
    report.add("Окно 2 > docker compose " + " ".join(client("zoo1")))
    window = subprocess.Popen(
        command, cwd=LAB, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, text=True,
    )
    try:
        window.stdin.write(f"create -e {path} second-window\n")
        window.stdin.flush()
        report.add(f"Окно 2 > create -e {path} second-window\n")
        deadline = time.monotonic() + 40
        while "second-window" not in compose(*client("zoo2", "get", path)).stdout:
            if time.monotonic() > deadline:
                raise TimeoutError("Эфемерный узел не появился")
        report.add("Окно 1, сессия второго окна открыта:")
        report.command(*client("zoo2", "get", "-s", path))
        window.stdin.close()
        window.wait(timeout=40)
        closed = time.monotonic()
        report.add("Окно 2 закрыто\n")
        while "second-window" in compose(*client("zoo2", "get", path)).stdout:
            if time.monotonic() - closed > 60:
                raise TimeoutError("Эфемерный узел не исчез")
        report.add("Окно 1, после закрытия второго окна:")
        result = report.command(*client("zoo2", "get", "-s", path))
        if "Node does not exist" not in result.stdout:
            raise RuntimeError("Нет сообщения об отсутствии узла")
        report.command(*client("zoo2", "ls", "/"))
    finally:
        if window.poll() is None:
            window.kill()


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    OUTPUTS.mkdir(exist_ok=True)
    result = compose("up", "-d", timeout=900)
    print(result.stdout)
    if result.returncode:
        raise SystemExit("docker compose up не сработал, проверьте, что Docker Desktop запущен")
    roles = wait_quorum(PORTS)
    check_roles()
    check_losses(roles)
    check_ephemeral()
    print("Все проверки ансамбля пройдены, выводы в папке outputs")


if __name__ == "__main__":
    main()
