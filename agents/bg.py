"""Background commands for workers (D7): anything that may run longer than a few seconds goes here, so
the worker keeps control and a runaway command is killed after 30 minutes.

  python3 -m agents.bg start NAME -- <command...>   start in the background, return at once
  python3 -m agents.bg status NAME                   running | exit <rc> | killed (cap)
  python3 -m agents.bg wait NAME [SECONDS]           wait up to SECONDS (default 60), then print status
  python3 -m agents.bg tail NAME [LINES]             last lines of output
"""
import os
import signal
import subprocess
import sys
import time

DIR = os.environ.get("BG_DIR", os.path.join(os.getcwd(), ".bg"))
CAP = int(os.environ.get("BG_CAP_SECONDS", "1800"))


def _p(name, ext):
    return os.path.join(DIR, f"{name}.{ext}")


def start(name, cmd):
    os.makedirs(DIR, exist_ok=True)
    out = open(_p(name, "out"), "w")
    # A small supervisor process enforces the cap and records the exit code.
    sup = [sys.executable, "-m", "agents.bg", "_supervise", name, str(CAP), "--", *cmd]
    subprocess.Popen(sup, stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
    print(f"started {name}")


def _supervise(name, cap, cmd):
    p = subprocess.Popen(cmd, start_new_session=True)
    try:
        rc = p.wait(timeout=cap)
        open(_p(name, "rc"), "w").write(str(rc))
    except subprocess.TimeoutExpired:
        os.killpg(p.pid, signal.SIGKILL)
        open(_p(name, "rc"), "w").write("killed")


def status(name):
    if os.path.exists(_p(name, "rc")):
        rc = open(_p(name, "rc")).read().strip()
        return "killed (30 min cap)" if rc == "killed" else f"exit {rc}"
    return "running" if os.path.exists(_p(name, "out")) else "unknown"


def main(argv):
    if not argv:
        print(__doc__); return 2
    op = argv[0]
    if op == "_supervise":
        _supervise(argv[1], int(argv[2]), argv[argv.index("--") + 1:]); return 0
    if op == "start" and "--" in argv:
        start(argv[1], argv[argv.index("--") + 1:]); return 0
    if op == "status":
        print(status(argv[1])); return 0
    if op == "wait":
        end = time.time() + (int(argv[2]) if len(argv) > 2 else 60)
        while time.time() < end and status(argv[1]) == "running":
            time.sleep(1)
        print(status(argv[1])); return 0
    if op == "tail":
        n = int(argv[2]) if len(argv) > 2 else 40
        print("".join(open(_p(argv[1], "out"), errors="replace").readlines()[-n:])); return 0
    print(__doc__); return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
