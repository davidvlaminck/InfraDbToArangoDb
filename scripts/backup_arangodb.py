import json
import subprocess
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
backup_root = repo_root / "backups"
import datetime
timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
output_dir = backup_root / f"{database}_{timestamp}"
output_dir.mkdir(parents=True, exist_ok=True)

import tempfile
cfg = tempfile.NamedTemporaryFile(mode="w", suffix=".conf", delete=False)
cfg.close()

subprocess.run([
    "arangodump",
    "--configuration", cfg.name,
    "--server.endpoint", host,
    "--server.username", user,
    "--server.password", password,
    "--server.database", database,
    "--output-directory", str(output_dir),
], check=True)

print(f"Backup complete: {output_dir}")
