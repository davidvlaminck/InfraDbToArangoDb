import json
import shutil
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

# keep only the most recent backup folder, delete the rest
if backup_root.exists():
    folders = sorted(
        [p for p in backup_root.iterdir() if p.is_dir()],
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    for old in folders[1:]:
        shutil.rmtree(old)

output_dir.mkdir(parents=True, exist_ok=True)

result = subprocess.run([
    "arangodump",
    "--configuration", "none",
    "--server.endpoint", host,
    "--server.username", user,
    "--server.password", password,
    "--server.database", database,
    "--output-directory", str(output_dir),
], capture_output=True, text=True, check=True)

if result.stdout:
    print(result.stdout, end="")
if result.stderr:
    print(result.stderr, end="")

files = list(output_dir.rglob("*"))
if not files:
    output_dir.rmdir()
    raise RuntimeError(f"arangodump completed but produced no files in {output_dir}")

print(f"Backup complete: {output_dir} ({len(files)} files)")
