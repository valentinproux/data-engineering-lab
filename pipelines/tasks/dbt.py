"""
Tâche d'exécution de commandes dbt depuis Prefect.
"""

from __future__ import annotations

import subprocess
import os
from typing import Optional
from prefect import task, get_run_logger
from pipelines.config import DBT_PROJECT_DIR, VENV_BIN


@task(name="run-dbt-command", retries=1, retry_delay_seconds=5)
def run_dbt_command(
    command: str = "run",
    select: Optional[str] = None,
    full_refresh: bool = False,
) -> dict:
    """
    Exécuter une commande dbt (run, test, build, etc.).

    Args:
        command: Commande dbt à exécuter (run, test, build, seed, snapshot, docs).
        select: Sélecteur dbt optionnel (ex: "+stg_titanic", "tag:daily").
        full_refresh: Si True, ajoute --full-refresh.

    Returns:
        Dictionnaire avec le résultat : {command, return_code, success, output}.
    """
    logger = get_run_logger()

    dbt_bin = os.path.join(VENV_BIN, "dbt")

    # Construire la commande
    cmd = [dbt_bin, command]
    if select:
        cmd.extend(["--select", select])
    if full_refresh and command in ("run", "build"):
        cmd.append("--full-refresh")

    cmd_str = " ".join(cmd)
    logger.info(f"Exécution : {cmd_str}")
    logger.info(f"Répertoire : {DBT_PROJECT_DIR}")

    # Exécuter
    result = subprocess.run(
        cmd,
        cwd=DBT_PROJECT_DIR,
        capture_output=True,
        text=True,
    )

    # Logger la sortie
    if result.stdout:
        for line in result.stdout.strip().split("\n"):
            logger.info(f"  [dbt] {line}")
    if result.stderr:
        for line in result.stderr.strip().split("\n"):
            if line.strip():
                logger.warning(f"  [dbt stderr] {line}")

    success = result.returncode == 0
    if success:
        logger.info(f"dbt {command} terminé avec succès")
    else:
        logger.error(f"dbt {command} échoué (code {result.returncode})")

    return {
        "command": cmd_str,
        "return_code": result.returncode,
        "success": success,
        "output": result.stdout,
    }
