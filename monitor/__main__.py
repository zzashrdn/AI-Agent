"""CLI:
  python -m monitor scan              one pass over failed tasks
  python -m monitor watch             scan every 60s
  python -m monitor pending           retries waiting for human approval
  python -m monitor approve <id>      approve a pending retry
  python -m monitor incidents         recent incidents
Options: --mode observe|approve|auto   --config path/to/config.yaml
"""
import argparse
import os
import time

ap = argparse.ArgumentParser(prog="pipeguard")
ap.add_argument("command", nargs="?", default="scan",
                choices=["scan", "watch", "pending", "approve", "incidents"])
ap.add_argument("arg", nargs="?")
ap.add_argument("--mode", choices=["observe", "approve", "auto"])
ap.add_argument("--config")
args = ap.parse_args()
if args.config:
    os.environ["PIPEGUARD_CONFIG"] = args.config
if args.mode:
    os.environ["PIPEGUARD_MODE"] = args.mode

from . import store  # noqa: E402  (imported after env vars are set)
from .agent import approve, build_graph, scan  # noqa: E402
from .config import mode  # noqa: E402


def show(rows):
    for r in rows:
        print(f"#{r['id']} {r['ts']} {r['dag_id']}/{r['task_id']} {r['category']}({r['confidence']:.2f}) "
              f"-> {r['action']} / {r['outcome']}\n    {r['root_cause']}")


if args.command == "watch":
    graph = build_graph()
    print(f"PipeGuard watching (mode={mode()}). Ctrl+C to stop.")
    while True:
        try:
            scan(graph)
        except Exception as e:  # keep the watcher alive through transient errors
            print(f"scan error: {type(e).__name__}: {e}")
        time.sleep(60)
elif args.command == "scan":
    scan(build_graph())
elif args.command == "pending":
    show(store.pending())
elif args.command == "approve":
    approve(int(args.arg))
elif args.command == "incidents":
    show(store.recent(20))