import subprocess
import time
from pathlib import Path
from uuid import uuid4

root = Path(__file__).resolve().parents[1]
label = uuid4().hex[:10]
project = "warehouse-test-" + label
compose = ["docker", "compose", "-p", project, "-f", "docker-compose.yml", "-f", "tests/ports.yml"]


def run(*args, **kwargs):
    return subprocess.run([*compose, *args], cwd=root, check=True, **kwargs)


def scenario(case):
    run("exec", "-T", "producer", "python", "-m", "tests.scenarios", case, label)


def ring():
    for _ in range(45):
        status = run("exec", "-T", "cassandra-1", "nodetool", "status", capture_output=True, text=True)
        if sum(line.startswith("UN ") for line in status.stdout.splitlines()) == 3:
            print(status.stdout, flush=True)
            return
        time.sleep(2)
    raise RuntimeError("expected three live nodes")


if __name__ == "__main__":
    try:
        run("build", "setup")
        run("up", "--no-build", "-d", "--wait", "--wait-timeout", "600")
        ring()
        scenario("functional")
        run("stop", "cassandra-2")
        scenario("node-down")
        run("start", "cassandra-2")
        ring()
        run("stop", "consumer")
        scenario("backlog")
        run("start", "consumer")
        scenario("recovered")
    except Exception:
        subprocess.run([*compose, "logs", "--tail", "60"], cwd=root)
        raise
    finally:
        run("down", "-v", "--remove-orphans")
