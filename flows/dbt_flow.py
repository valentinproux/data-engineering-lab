"""
dbt Flow - Exécution de dbt orchestrée par Prefect
=====================================================
Ce flow exécute les commandes dbt dans l'ordre :
    1. dbt debug  → vérifier la connexion
    2. dbt run    → exécuter les modèles
    3. dbt test   → lancer les tests

Il capture les outputs, logs les résultats, et retourne succès/échec.

Usage :
    python flows/dbt_flow.py
"""

import subprocess
from pathlib import Path
from typing import Optional
from prefect import flow, task, get_run_logger

# ─── Configuration ───────────────────────────────────────────
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DBT_PROJECT_DIR = str(PROJECT_ROOT / "dbt_project")
DBT_BIN = str(PROJECT_ROOT / ".venv" / "bin" / "dbt")


# ─── Tasks ───────────────────────────────────────────────────

@task(name="dbt-debug", retries=1, retry_delay_seconds=3)
def dbt_debug() -> dict:
    """
    Exécuter 'dbt debug' pour vérifier la connexion à DuckDB.

    Returns:
        Dictionnaire avec {success, output, command}.
    """
    logger = get_run_logger()
    logger.info("🔍 Vérification de la connexion dbt...")

    result = subprocess.run(
        [DBT_BIN, "debug"],
        cwd=DBT_PROJECT_DIR,
        capture_output=True,
        text=True,
    )

    # Logger chaque ligne de sortie
    for line in result.stdout.strip().split("\n"):
        if line.strip():
            logger.info(f"  [dbt] {line}")

    success = result.returncode == 0
    if success:
        logger.info("✅ dbt debug : connexion OK")
    else:
        logger.error("❌ dbt debug : échec de connexion")
        if result.stderr:
            logger.error(f"  stderr: {result.stderr}")

    return {
        "command": "dbt debug",
        "success": success,
        "output": result.stdout,
        "return_code": result.returncode,
    }


@task(name="dbt-run", retries=1)
def dbt_run(select: Optional[str] = None) -> dict:
    """
    Exécuter 'dbt run' pour construire les modèles.

    Args:
        select: Sélecteur dbt optionnel (ex: "stg_titanic", "+survival_by_class").
                None = tous les modèles.

    Returns:
        Dictionnaire avec {success, output, command, models_count}.
    """
    logger = get_run_logger()

    cmd = [DBT_BIN, "run"]
    if select:
        cmd.extend(["--select", select])
        logger.info(f"🏗️  Exécution de dbt run --select {select}")
    else:
        logger.info("🏗️  Exécution de dbt run (tous les modèles)")

    result = subprocess.run(
        cmd,
        cwd=DBT_PROJECT_DIR,
        capture_output=True,
        text=True,
    )

    # Compter les modèles réussis
    models_ok = result.stdout.count("[OK")
    models_err = result.stdout.count("[ERROR")

    for line in result.stdout.strip().split("\n"):
        if line.strip():
            logger.info(f"  [dbt] {line}")

    success = result.returncode == 0
    if success:
        logger.info(f"✅ dbt run : {models_ok} modèle(s) OK")
    else:
        logger.error(f"❌ dbt run : {models_err} erreur(s)")

    return {
        "command": " ".join(cmd),
        "success": success,
        "output": result.stdout,
        "return_code": result.returncode,
        "models_ok": models_ok,
        "models_error": models_err,
    }


@task(name="dbt-test", retries=1)
def dbt_test(select: Optional[str] = None) -> dict:
    """
    Exécuter 'dbt test' pour valider les modèles.

    Args:
        select: Sélecteur dbt optionnel. None = tous les tests.

    Returns:
        Dictionnaire avec {success, output, command, tests_passed, tests_failed}.
    """
    logger = get_run_logger()

    cmd = [DBT_BIN, "test"]
    if select:
        cmd.extend(["--select", select])
        logger.info(f"🧪 Exécution de dbt test --select {select}")
    else:
        logger.info("🧪 Exécution de dbt test (tous les tests)")

    result = subprocess.run(
        cmd,
        cwd=DBT_PROJECT_DIR,
        capture_output=True,
        text=True,
    )

    # Compter les tests
    tests_pass = result.stdout.count("[Pass")
    tests_fail = result.stdout.count("[Fail")
    tests_warn = result.stdout.count("[Warn")

    for line in result.stdout.strip().split("\n"):
        if line.strip():
            logger.info(f"  [dbt] {line}")

    success = result.returncode == 0
    if success:
        logger.info(f"✅ dbt test : {tests_pass} test(s) OK")
    else:
        logger.error(f"❌ dbt test : {tests_fail} échec(s), {tests_warn} warning(s)")

    return {
        "command": " ".join(cmd),
        "success": success,
        "output": result.stdout,
        "return_code": result.returncode,
        "tests_passed": tests_pass,
        "tests_failed": tests_fail,
        "tests_warned": tests_warn,
    }


# ─── Flow ────────────────────────────────────────────────────

@flow(name="dbt-flow", log_prints=True)
def dbt_flow(
    select: Optional[str] = None,
    skip_debug: bool = False,
    skip_tests: bool = False,
) -> dict:
    """
    Pipeline dbt complet : debug → run → test.

    Args:
        select: Sélecteur de modèles dbt (None = tous).
        skip_debug: Passer l'étape dbt debug.
        skip_tests: Passer l'étape dbt test.

    Returns:
        Résumé complet de l'exécution dbt.
    """
    print("=" * 60)
    print("  DBT FLOW - debug → run → test")
    print("=" * 60)

    results = {"status": "SUCCESS"}

    # Étape 1 : dbt debug
    if not skip_debug:
        debug_result = dbt_debug()
        results["debug"] = debug_result
        if not debug_result["success"]:
            print("❌ dbt debug a échoué — arrêt du pipeline")
            results["status"] = "FAILED"
            return results
    else:
        print("⏭️  dbt debug : skip")

    # Étape 2 : dbt run
    run_result = dbt_run(select=select)
    results["run"] = run_result
    if not run_result["success"]:
        print("❌ dbt run a échoué — arrêt du pipeline")
        results["status"] = "FAILED"
        return results

    # Étape 3 : dbt test
    if not skip_tests:
        test_result = dbt_test(select=select)
        results["test"] = test_result
        if not test_result["success"]:
            results["status"] = "PARTIAL"
    else:
        print("⏭️  dbt test : skip")

    # Résumé
    print("\n" + "=" * 60)
    print("  RÉSUMÉ DBT FLOW")
    print("=" * 60)
    if "debug" in results:
        print(f"  dbt debug : {'✅ OK' if results['debug']['success'] else '❌ FAIL'}")
    print(f"  dbt run   : {'✅ OK' if results['run']['success'] else '❌ FAIL'}"
          f" ({results['run']['models_ok']} modèles)")
    if "test" in results:
        print(f"  dbt test  : {'✅ OK' if results['test']['success'] else '❌ FAIL'}"
              f" ({results['test']['tests_passed']} pass, {results['test']['tests_failed']} fail)")
    print(f"  Statut    : {results['status']}")
    print("=" * 60)

    return results


# ─── Point d'entrée ──────────────────────────────────────────
if __name__ == "__main__":
    dbt_flow()
