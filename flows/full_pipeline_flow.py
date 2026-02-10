"""
Full Pipeline Flow - Pipeline complet orchestré par Prefect
=============================================================
Ce flow orchestre le pipeline de données complet :
    1. Ingestion des données (task)
    2. Exécution dbt (subflow)
    3. Checks de qualité (task)
    4. Notification de fin (task)

Chaque étape dépend de la précédente, avec retry et gestion d'erreurs.

Usage :
    python flows/full_pipeline_flow.py
    python flows/full_pipeline_flow.py --skip-dbt
"""

import sys
import duckdb
from pathlib import Path
from datetime import datetime

# Ajouter la racine du projet au path pour les imports
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from prefect import flow, task, get_run_logger

# Importer le subflow dbt
from flows.dbt_flow import dbt_flow

# Importer les tasks
from tasks.quality_checks import check_row_count, check_nulls, check_duplicates
from tasks.data_ingestion import load_to_duckdb

# ─── Configuration ───────────────────────────────────────────
DB_PATH = str(Path(__file__).resolve().parent.parent / "data" / "warehouse.duckdb")


# ─── Tasks ───────────────────────────────────────────────────

@task(name="check-source-data", retries=2, retry_delay_seconds=5)
def check_source_data() -> dict:
    """
    Vérifier que les données sources existent et sont valides.

    Returns:
        Dictionnaire avec les stats des données sources :
        {table, row_count, column_count, columns}.
    """
    logger = get_run_logger()
    logger.info("🔍 Vérification des données sources...")

    try:
        conn = duckdb.connect(DB_PATH, read_only=True)
        count = conn.execute("SELECT COUNT(*) FROM raw.titanic").fetchone()[0]
        cols = conn.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema='raw' AND table_name='titanic'"
        ).fetchall()
        col_names = [c[0] for c in cols]
        conn.close()

        logger.info(f"✅ raw.titanic : {count} lignes, {len(col_names)} colonnes")
        return {
            "table": "raw.titanic",
            "row_count": count,
            "column_count": len(col_names),
            "columns": col_names,
        }

    except duckdb.IOException as e:
        if "Conflicting lock" in str(e):
            logger.error("❌ Base DuckDB verrouillée ! Ferme DBeaver.")
        raise
    except Exception as e:
        logger.error(f"❌ Données sources introuvables : {e}")
        raise


@task(name="run-quality-checks")
def run_quality_checks() -> dict:
    """
    Lancer une batterie de checks de qualité sur les données.

    Returns:
        Dictionnaire avec les résultats {total, passed, failed, checks}.
    """
    logger = get_run_logger()
    logger.info("🔍 Lancement des checks de qualité...")

    checks = []

    # Check 1 : nombre de lignes dans raw.titanic
    checks.append({
        "name": "raw.titanic row count >= 800",
        "passed": check_row_count("raw.titanic", expected_min=800),
    })

    # Check 2 : pas de NULL sur PassengerId
    checks.append({
        "name": "raw.titanic.PassengerId no nulls",
        "passed": check_nulls("raw.titanic", "PassengerId"),
    })

    # Check 3 : pas de doublons sur PassengerId
    checks.append({
        "name": "raw.titanic.PassengerId no duplicates",
        "passed": check_duplicates("raw.titanic", "PassengerId"),
    })

    # Check 4 : pas de NULL sur Survived
    checks.append({
        "name": "raw.titanic.Survived no nulls",
        "passed": check_nulls("raw.titanic", "Survived"),
    })

    # Résumé
    total = len(checks)
    passed = sum(1 for c in checks if c["passed"])
    failed = total - passed

    result = {
        "total": total,
        "passed": passed,
        "failed": failed,
        "checks": checks,
    }

    if failed == 0:
        logger.info(f"✅ Tous les checks passent ({passed}/{total})")
    else:
        logger.error(f"❌ {failed}/{total} check(s) échoué(s)")

    return result


@task(name="send-notification")
def send_notification(
    pipeline_name: str,
    status: str,
    details: dict,
) -> None:
    """
    Envoyer une notification de fin de pipeline.

    En production, ce serait Slack, email, PagerDuty, etc.
    Ici, on affiche dans les logs.

    Args:
        pipeline_name: Nom du pipeline.
        status: SUCCESS, PARTIAL, ou FAILED.
        details: Détails de l'exécution.
    """
    logger = get_run_logger()

    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    icons = {"SUCCESS": "✅", "PARTIAL": "⚠️", "FAILED": "❌"}
    icon = icons.get(status, "ℹ️")

    logger.info(f"\n{'='*60}")
    logger.info(f"📬 NOTIFICATION - {pipeline_name}")
    logger.info(f"{'='*60}")
    logger.info(f"  {icon} Statut   : {status}")
    logger.info(f"  🕐 Timestamp : {timestamp}")

    if "source" in details:
        logger.info(f"  📊 Source    : {details['source']}")
    if "quality" in details:
        q = details["quality"]
        logger.info(f"  🔍 Qualité   : {q['passed']}/{q['total']} checks OK")
    if "dbt" in details:
        d = details["dbt"]
        logger.info(f"  🏗️  dbt       : {d}")

    logger.info(f"{'='*60}")


# ─── Flow principal ──────────────────────────────────────────

@flow(name="full-pipeline", log_prints=True)
def full_pipeline_flow(skip_dbt: bool = False) -> dict:
    """
    Pipeline complet : Ingestion → dbt → Qualité → Notification.

    Ce flow orchestre toutes les étapes du pipeline de données.
    Les étapes sont exécutées séquentiellement, chacune dépend de la précédente.

    Args:
        skip_dbt: Si True, saute l'étape dbt (utile pour tester).

    Returns:
        Résumé complet de l'exécution.
    """
    print("=" * 60)
    print("  FULL PIPELINE FLOW")
    print("  Ingestion → dbt → Qualité → Notification")
    print("=" * 60)

    result = {"status": "SUCCESS", "steps": {}}

    # ── Étape 1 : Vérifier les données sources ──────────────
    print("\n📦 ÉTAPE 1/4 : Vérification des données sources")
    try:
        source_info = check_source_data()
        result["steps"]["source"] = source_info
        print(f"   ✅ {source_info['row_count']} lignes dans {source_info['table']}")
    except Exception as e:
        print(f"   ❌ Échec : {e}")
        result["status"] = "FAILED"
        result["error"] = str(e)
        send_notification("full-pipeline", "FAILED", result.get("steps", {}))
        return result

    # ── Étape 2 : Exécuter dbt (subflow) ────────────────────
    if not skip_dbt:
        print("\n🏗️  ÉTAPE 2/4 : Exécution de dbt (subflow)")
        try:
            dbt_result = dbt_flow()
            result["steps"]["dbt"] = dbt_result["status"]
            if dbt_result["status"] == "FAILED":
                print("   ⚠️ dbt a échoué, mais on continue")
                result["status"] = "PARTIAL"
        except Exception as e:
            print(f"   ❌ Échec dbt : {e}")
            result["steps"]["dbt"] = "FAILED"
            result["status"] = "PARTIAL"
    else:
        print("\n⏭️  ÉTAPE 2/4 : dbt - SKIP")
        result["steps"]["dbt"] = "SKIPPED"

    # ── Étape 3 : Checks de qualité ─────────────────────────
    print("\n🔍 ÉTAPE 3/4 : Vérifications de qualité")
    try:
        quality = run_quality_checks()
        result["steps"]["quality"] = quality
        if quality["failed"] > 0:
            result["status"] = "PARTIAL"
    except Exception as e:
        print(f"   ❌ Échec qualité : {e}")
        result["steps"]["quality"] = {"error": str(e)}
        result["status"] = "PARTIAL"

    # ── Étape 4 : Notification ──────────────────────────────
    print("\n📬 ÉTAPE 4/4 : Notification")
    send_notification(
        pipeline_name="full-pipeline",
        status=result["status"],
        details=result["steps"],
    )

    # ── Résumé final ────────────────────────────────────────
    print("\n" + "=" * 60)
    print("  RÉSUMÉ FINAL")
    print("=" * 60)
    for step, info in result["steps"].items():
        if isinstance(info, dict):
            print(f"  {step:15} : OK")
        else:
            print(f"  {step:15} : {info}")
    print(f"  {'statut':15} : {result['status']}")
    print("=" * 60)

    return result


# ─── Point d'entrée ──────────────────────────────────────────
if __name__ == "__main__":
    skip = "--skip-dbt" in sys.argv
    full_pipeline_flow(skip_dbt=skip)
