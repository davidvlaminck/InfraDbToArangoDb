import json
import subprocess
import sys
from pathlib import Path

settings_path = Path(__file__).resolve().parent.parent.parent / "config" / "settings_arangodb.json"
with open(settings_path) as f:
    settings = json.load(f)

db = settings["databases"]["prd"]
database = db["database"]
user = db["user"]
password = db["password"]
hosts = db.get("hosts") or ["http://127.0.0.1:8529"]
host = hosts[0].replace("http://", "http+tcp://").replace("https://", "https+ssl://")

repo_root = Path(__file__).resolve().parent.parent
if len(sys.argv) >= 2:
    input_dir = Path(sys.argv[1])
else:
    candidates = sorted((repo_root / "backups").glob(f"{database}_*"), reverse=True)
    input_dir = candidates[0] if candidates else None

if not input_dir or not input_dir.is_dir():
    print("No backup directory found. Provide a path.", file=sys.stderr)
    sys.exit(1)

import tempfile
cfg = tempfile.NamedTemporaryFile(mode="w", suffix=".conf", delete=False)
cfg.close()

subprocess.run([
    "arangorestore",
    "--configuration", cfg.name,
    "--server.endpoint", host,
    "--server.username", user,
    "--server.password", password,
    "--server.database", database,
    "--input-directory", str(input_dir),
], check=True)

print("Restore complete.")
