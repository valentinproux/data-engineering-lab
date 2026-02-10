"""
Tasks dbt Runner
===================
Wrapper Prefect pour exécuter des commandes dbt et parser les résultats.

Usage dans un flow :
    from tasks.dbt_runner import run_dbt_command, parse_dbt_results

    @flow
    def my_flow():
        result = run_dbt_command("run")
        summary = parse_dbt_results(result["output"])
"""

import subprocess
import re
from pathlib import Path
from prefect import task, get_run_logger

# ─── Configuration ───────────────────────────────────────────
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DBT_PROJECT_DIR = str(PROJECT_ROOT / "dbt_project")
DBT_BIN = str(PROJECT_ROOT / ".venv" / "bin" / "dbt")


@task(name="run-dbt-command", retries=1, retry_delay_seconds=5)
def run_dbt_command(command: str, select: str = "", extra_args: str = "") -> dict:
    """
    Exécuter une commande dbt arbitraire.

    Args:
        command: Commande dbt (run, test, debug, build, seed, snapshot, etc.).
        select: Sélecteur de modèles (ex: "stg_titanic", "+analytics").
        extra_args: Arguments supplémentaires (ex: "--full-refresh").

    Returns:
        Dictionnaire avec {command, success, output, stderr, return_code}.

    Examples:
        run_dbt_command("run")
        run_dbt_command("run", select="stg_titanic+")
        run_dbt_command("run", extra_args="--full-refresh")
        run_dbt_command("test", select="source:raw")
    """
    logger = get_run_logger()

    # Construire la commande
    cmd = [DBT_BIN, command]
    if select:
        cmd.extend(["--select", select])
    if extra_args:
        cmd.extend(extra_args.split())

    cmd_str = " ".join(cmd)
    logger.info(f"🚀 Exécution : {cmd_str}")
    logger.info(f"   Répertoire : {DBT_PROJECT_DIR}")

    # Exécuter
    result = subprocess.run(
        cmd,
        cwd=DBT_PROJECT_DIR,
        capture_output=True,
        text=True,
    )

    # Logger la sortie
    for line in result.stdout.strip().split("\n"):
        if line.strip():
            logger.info(f"  [dbt] {line}")

    if result.stderr:
        for line in result.stderr.strip().split("\n"):
            if line.strip():
                logger.warning(f"  [dbt stderr] {line}")

    success = result.returncode == 0
    if success:
        logger.info(f"✅ dbt {command} terminé avec succès")
    else:
        logger.error(f"❌ dbt {command} a échoué (code {result.returncode})")

    return {
        "command": cmd_str,
        "success": success,
        "output": result.stdout,
        "stderr": result.stderr,
        "return_code": result.returncode,
    }


@task(name="parse-dbt-results")
def parse_dbt_results(output: str) -> dict:
    """
    Parser la sortie d'une commande dbt pour extraire les métriques.

    Args:
        output: Sortie stdout d'une commande dbt.

    Returns:
        Dictionnaire avec les métriques extraites :
        {total, ok, error, skip, warn, models, tests}.
    """
    logger = get_run_logger()

    # Compter les résultats
    ok_count = len(re.findall(r'\[OK', output))
    error_count = len(re.findall(r'\[ERROR', output))
    skip_count = len(re.findall(r'\[SKIP', output))
    pass_count = len(re.findall(r'\[Pass', output))
    fail_count = len(re.findall(r'\[Fail', output))
    warn_count = len(re.findall(r'\[Warn', output))

    # Extraire les noms de modèles
    models = re.findall(r'(?:OK|ERROR|SKIP)\s+\d+\s+of\s+\d+\s+(\S+)', output)

    summary = {
        "models_ok": ok_count,
        "models_error": error_count,
        "models_skip": skip_count,
        "tests_pass": pass_count,
        "tests_fail": fail_count,
        "tests_warn": warn_count,
        "total": ok_count + error_count + skip_count + pass_count + fail_count + warn_count,
        "models": models,
    }

    logger.info(f"📊 Résultats dbt :")
    logger.info(f"   Modèles : {ok_count} OK, {error_count} erreur(s), {skip_count} skip")
    logger.info(f"   Tests   : {pass_count} pass, {fail_count} fail, {warn_count} warn")

    return summary
