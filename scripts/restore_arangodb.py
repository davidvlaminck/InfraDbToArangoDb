import argparse
import json
import os
import shutil
import subprocess
import sys
import uuid
from pathlib import Path

from arango import ArangoClient


DATABASE_NAME = "InfraDB"
REPOSITORY_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_BACKUP_DIR = Path(
    os.environ.get("ARANGODB_BACKUP_DIR", REPOSITORY_ROOT / "backups")
)
CONFIG_PATH = Path(__file__).resolve().parents[2] / "config" / "settings_arangodb.json"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=f"Replace the {DATABASE_NAME} database from an ArangoDB dump."
    )
    parser.add_argument(
        "backup_dir",
        nargs="?",
        type=Path,
        default=DEFAULT_BACKUP_DIR,
        help=f"Dump directory (default: {DEFAULT_BACKUP_DIR})",
    )
    parser.add_argument(
        "--container",
        default="arangodb",
        help="Name of the running ArangoDB Docker container (default: arangodb)",
    )
    parser.add_argument(
        "--yes",
        action="store_true",
        help="Skip the interactive database-name confirmation.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    backup_dir = args.backup_dir
    if not backup_dir.is_dir() or not any(backup_dir.iterdir()):
        print(f"Backup directory does not exist or is empty: {backup_dir}", file=sys.stderr)
        return 1

    docker_executable = shutil.which("docker")
    if docker_executable is None:
        print("Cannot find Docker CLI on PATH.", file=sys.stderr)
        return 1

    version_check = subprocess.run(
        [docker_executable, "exec", args.container, "arangorestore", "--version"],
        capture_output=True,
        text=True,
    )
    if version_check.returncode != 0:
        print(
            f"Cannot run arangorestore in Docker container {args.container}: "
            f"{version_check.stderr.strip()}",
            file=sys.stderr,
        )
        return 1
    version = next(iter(version_check.stdout.splitlines()), "version unknown")
    print(f"Using container arangorestore {version}.")

    if not args.yes:
        if not sys.stdin.isatty():
            print(
                f"Refusing to replace {DATABASE_NAME} without interactive confirmation. "
                "Run with --yes to confirm explicitly.",
                file=sys.stderr,
            )
            return 1
        try:
            confirmation = input(
                f"This will drop and recreate {DATABASE_NAME}. "
                f"Type {DATABASE_NAME} to continue: "
            )
        except EOFError:
            print("No confirmation received; restore cancelled.", file=sys.stderr)
            return 1
        if confirmation.strip() != DATABASE_NAME:
            print("Restore cancelled.", file=sys.stderr)
            return 1

    with CONFIG_PATH.open(encoding="utf-8") as settings_file:
        settings = json.load(settings_file)
    db_settings = settings["databases"]["prd"]
    username = db_settings["user"]
    password = db_settings["password"]
    hosts = db_settings.get("hosts") or ["http://127.0.0.1:8529"]
    if isinstance(hosts, str):
        hosts = [hosts]
    if not hosts:
        raise ValueError("No ArangoDB hosts are configured.")

    container_restore_parent = f"/tmp/arangorestore-{uuid.uuid4().hex}"
    container_backup_dir = f"{container_restore_parent}/{backup_dir.name}"
    try:
        subprocess.run(
            [
                docker_executable,
                "exec",
                args.container,
                "mkdir",
                "-p",
                container_restore_parent,
            ],
            check=True,
        )
        subprocess.run(
            [
                docker_executable,
                "cp",
                str(backup_dir),
                f"{args.container}:{container_restore_parent}",
            ],
            check=True,
        )
        subprocess.run(
            [
                docker_executable,
                "exec",
                args.container,
                "test",
                "-d",
                container_backup_dir,
            ],
            check=True,
        )

        client = ArangoClient(hosts=hosts, request_timeout=1200)
        try:
            system_db = client.db("_system", username=username, password=password)
            if system_db.has_database(DATABASE_NAME):
                print(f"Dropping existing database {DATABASE_NAME}...")
                system_db.delete_database(DATABASE_NAME)

            print(f"Creating database {DATABASE_NAME}...")
            if not system_db.create_database(
                DATABASE_NAME,
                users=[{"username": username, "password": password, "active": True}],
            ):
                raise RuntimeError(f"Could not create database {DATABASE_NAME}.")
        finally:
            client.close()

        subprocess.run(
            [
                docker_executable,
                "exec",
                args.container,
                "arangorestore",
                "--server.endpoint",
                "http+tcp://127.0.0.1:8529",
                "--server.username",
                username,
                "--server.password",
                password,
                "--server.database",
                DATABASE_NAME,
                "--input-directory",
                container_backup_dir,
            ],
            check=True,
        )
    finally:
        cleanup = subprocess.run(
            [
                docker_executable,
                "exec",
                args.container,
                "rm",
                "-rf",
                "--",
                container_restore_parent,
            ],
            capture_output=True,
            text=True,
        )
        if cleanup.returncode != 0:
            print(
                f"Warning: could not remove staged backup directory "
                f"{container_restore_parent}: {cleanup.stderr.strip()}",
                file=sys.stderr,
            )

    print(f"Restore complete: {DATABASE_NAME}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
