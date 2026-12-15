"""Compare two payloads across two clients, sequentially. --live spends quota."""
import argparse
import json
from pathlib import Path
import subprocess
import sys

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("attempt", type=int)
parser.add_argument("--live", action="store_true")
parser.add_argument("--reverse", action="store_true")
args = parser.parse_args()
cases = [("original", "httpx"), ("omni", "urllib"), ("omni", "httpx"), ("original", "urllib")]
for variant, client in reversed(cases) if args.reverse else cases:
    command = [sys.executable, str(Path(__file__).with_name("replay_codex.py")),
               str(args.attempt), variant, client]
    if args.live:
        command.append("--live")
    row = json.loads(subprocess.check_output(command, timeout=70))
    print(json.dumps(row), flush=True)
    if row.get("status"):
        break
