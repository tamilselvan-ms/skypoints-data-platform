"""Run dbt against the file-backed warehouse with the Python connection closed."""

import os
import subprocess
import sys
from tempfile import TemporaryDirectory

from src.ingestion import ROOT


def dbt_command(path, *arguments, target="local"):
    env = {**os.environ, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
    if path is not None:
        env["SKYPOINTS_DB"] = str(path.resolve())
    command = [
        sys.executable, "-c", "from dbt.cli.main import cli; cli()", *arguments,
        "--target", target, "--project-dir", str(ROOT / "dbt"), "--profiles-dir", str(ROOT / "dbt"),
    ]
    with TemporaryDirectory(prefix="skypoints-dbt-") as directory:
        env.update(DBT_TARGET_PATH=directory, DBT_LOG_PATH=directory)
        subprocess.run(command, env=env, check=True)


def stage_members(path):
    dbt_command(path, "build", "--select", "+quarantine_members", "--indirect-selection", "cautious")
