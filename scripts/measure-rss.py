#!/usr/bin/env python3
"""Linux release smoke benchmark. Run from the workspace after cargo build --release."""
import ctypes
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import tempfile
import time

BINARY = Path("target/release/axon").resolve(strict=True)
PANES = 5
OUTPUT = 3 * 1024 * 1024  # More than the 2 MiB raw output ring.


def wait_for(check):
    deadline = time.monotonic() + 30
    while not check():
        if time.monotonic() >= deadline:
            raise TimeoutError("benchmark did not settle")
        time.sleep(0.05)


def field(pid, name, source="status"):
    lines = Path(f"/proc/{pid}/{source}").read_text().splitlines()
    return int(next(line.split()[1] for line in lines if line.startswith(name + ":")))


def rss(pid):
    return field(pid, "VmRSS")


def run(root):
    env = dict(HOME=str(root), PATH="/usr/bin:/bin", SHELL="/bin/sh",
               AXON_CONFIG=str(root / "config.toml"))
    (root / "config.toml").write_text(
        f'node_id="bench"\nlisten="127.0.0.1:0"\nunix_socket="{root}/axon.sock"\n'
        f'db_path="{root}/axon.db"\npush_relay_url="off"\n'
    )

    def cli(*args):
        return subprocess.check_output([BINARY, *args], cwd=root, env=env,
                                       text=True, timeout=15).strip()

    keys = []
    daemon = subprocess.Popen([BINARY, "daemon"], cwd=root, env=env)
    try:
        wait_for((root / "axon.sock").exists)
        time.sleep(3)
        print(f"binary={BINARY.stat().st_size} bytes, idle daemon={rss(daemon.pid)} KiB")
        print(f"idle RssAnon={field(daemon.pid, 'RssAnon')}, "
              f"RssFile={field(daemon.pid, 'RssFile')} KiB")
        for i in range(PANES):
            command = (f"head -c {OUTPUT} /dev/zero | tr '\\000' x && "
                       f"touch ready-{i} && exec sleep 120")
            keys.append(cli("new", "--cmd", command))
        wait_for(lambda: all((root / f"ready-{i}").exists() for i in range(PANES)))
        time.sleep(2)
        with sqlite3.connect(f"file:{root}/axon.db?mode=ro", uri=True) as db:
            children = [row[0] for row in db.execute(
                "SELECT child_pid FROM pane_instances WHERE lifecycle_state='live'")]
            shims = {field(pid, "PPid") for pid in children}
            assert len(children) == len(shims) == PANES
            assert all(Path(f"/proc/{pid}/exe").samefile(BINARY) for pid in shims)
            main = rss(daemon.pid)
            workers = [rss(pid) for pid in sorted(shims)]
            tasks = [rss(pid) for pid in children]
            total = main + sum(workers)
            print(f"full daemon={main}, shims={workers}, daemon+shims={total} KiB")
            print(f"sleep={tasks}, including PTY children={total + sum(tasks)} KiB")
            # Summing RSS counts shared executable pages once per process.
            if Path("/proc/self/smaps_rollup").exists():
                pss = sum(field(p, "Pss", "smaps_rollup") for p in [daemon.pid, *shims])
                print(f"daemon+shims PSS={pss} KiB")
            while keys:
                cli("kill", keys[-1])
                keys.pop()
            wait_for(lambda: db.execute(
                "SELECT COUNT(*) FROM pane_instances WHERE final_offset >= ?",
                (OUTPUT,)).fetchone()[0] == PANES)
            print("final offsets:", [r[0] for r in db.execute(
                "SELECT final_offset FROM pane_instances")])
        db.close()
    finally:
        for key in keys:
            try:
                cli("kill", key)
            except subprocess.SubprocessError:
                pass
        daemon.terminate()
        try:
            daemon.wait(timeout=10)
        except subprocess.TimeoutExpired:
            daemon.kill()
            daemon.wait()


if __name__ == "__main__":
    # Adopt detached shims even on early failure. Only this benchmark's
    # unreaped children can appear in this single-threaded process's list.
    if ctypes.CDLL(None).prctl(36, 1, 0, 0, 0):  # PR_SET_CHILD_SUBREAPER
        raise OSError("cannot enable subreaper")
    with tempfile.TemporaryDirectory(prefix="axon-rss-", dir="/tmp") as directory:
        try:
            run(Path(directory))
        finally:
            own = Path(f"/proc/self/task/{os.getpid()}/children")
            while pids := own.read_text().split():
                for child in map(int, pids):
                    if not os.waitpid(child, os.WNOHANG)[0]:
                        os.kill(child, signal.SIGKILL)
                        os.waitpid(child, 0)
    print("children=0, temporary directory removed")
