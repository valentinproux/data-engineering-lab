"""
Master Pipeline Flow - Pipeline end-to-end automatisé
======================================================
Flow Prefect principal qui orchestre le workflow complet :

    1. Ingestion APIs (REST Countries + Open-Meteo)
    2. Load dans raw (DuckDB)
    3. dbt run (staging + analytics)
    4. dbt test (quality checks)
    5. Tests custom qualité
    6. Notifier que NAO est à jour
    7. Générer rapport automatique
    8. Notification finale + métriques

Chaque étape dépend de la précédente, avec retry et gestion d'erreurs.

Usage :
    python flows/master_pipeline_flow.py
    python flows/master_pipeline_flow.py --skip-api
    python flows/master_pipeline_flow.py --skip-report
    make flow-master
"""

import sys
import time
from pathlib import Path
from datetime import datetime

# Ajouter la racine du projet au path
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from prefect import flow, task, get_run_logger

# ─── Configuration ───────────────────────────────────────────
DB_PATH = str(PROJECT_ROOT / "data" / "warehouse.duckdb")
DBT_PROJECT_DIR = str(PROJECT_ROOT / "dbt_project")
DBT_BIN = str(PROJECT_ROOT / ".venv" / "bin" / "dbt")


# ─── Tasks d'ingestion ──────────────────────────────────────

@task(name="ingest-countries", retries=2, retry_delay_seconds=10)
def ingest_countries() -> dict:
    """Ingérer les données REST Countries → raw.countries."""
    logger = get_run_logger()
    logger.info("🌍 Ingestion REST Countries...")

    try:
        from pipelines.api_ingestion.rest_countries import RestCountriesAPI

        api = RestCountriesAPI()
        df = api.fetch_all_countries()
        count = api.load_to_duckdb(df, table="raw.countries")
        logger.info(f"✅ {count} pays → raw.countries")
        return {"table": "raw.countries", "rows": count, "status": "SUCCESS"}

    except Exception as e:
        logger.error(f"❌ REST Countries : {e}")
        return {"table": "raw.countries", "rows": 0, "status": f"FAILED: {e}"}


@task(name="ingest-weather", retries=2, retry_delay_seconds=10)
def ingest_weather(start_date: str, end_date: str) -> dict:
    """Ingérer les données Open-Meteo → raw.weather."""
    logger = get_run_logger()
    logger.info(f"🌤️  Ingestion Open-Meteo ({start_date} → {end_date})...")

    try:
        from pipelines.api_ingestion.open_meteo import OpenMeteoAPI

        api = OpenMeteoAPI()
        df = api.fetch_titanic_ports_weather(start_date, end_date)
        count = api.load_to_duckdb(df, table="raw.weather")
        logger.info(f"✅ {count} lignes météo → raw.weather")
        return {"table": "raw.weather", "rows": count, "status": "SUCCESS"}

    except Exception as e:
        logger.error(f"❌ Open-Meteo : {e}")
        return {"table": "raw.weather", "rows": 0, "status": f"FAILED: {e}"}


# ─── Tasks dbt ──────────────────────────────────────────────

@task(name="dbt-run-models")
def dbt_run_models() -> dict:
    """Exécuter dbt run (staging + analytics)."""
    import subprocess

    logger = get_run_logger()
    logger.info("🏗️  dbt run (tous les modèles)...")

    result = subprocess.run(
        [DBT_BIN, "run"], cwd=DBT_PROJECT_DIR, capture_output=True, text=True,
    )

    for line in result.stdout.strip().split("\n"):
        if line.strip():
            logger.info(f"  [dbt] {line}")

    success = result.returncode == 0
    status = "SUCCESS" if success else "FAILED"
    logger.info(f"{'✅' if success else '❌'} dbt run : {status}")

    return {"command": "dbt run", "status": status, "output": result.stdout}


@task(name="dbt-run-tests")
def dbt_run_tests() -> dict:
    """Exécuter dbt test (quality checks SQL)."""
    import subprocess

    logger = get_run_logger()
    logger.info("🧪 dbt test...")

    result = subprocess.run(
        [DBT_BIN, "test"], cwd=DBT_PROJECT_DIR, capture_output=True, text=True,
    )

    for line in result.stdout.strip().split("\n"):
        if line.strip():
            logger.info(f"  [dbt] {line}")

    success = result.returncode == 0
    status = "SUCCESS" if success else "FAILED"
    logger.info(f"{'✅' if success else '❌'} dbt test : {status}")

    return {"command": "dbt test", "status": status, "output": result.stdout}


# ─── Tasks qualité ──────────────────────────────────────────

@task(name="custom-quality-checks")
def custom_quality_checks() -> dict:
    """Lancer les checks de qualité custom sur les données."""
    import duckdb

    logger = get_run_logger()
    logger.info("🔍 Checks de qualité custom...")

    checks = []
    conn = duckdb.connect(DB_PATH, read_only=True)

    try:
        # Check 1 : raw.titanic a au moins 800 lignes
        count = conn.execute("SELECT COUNT(*) FROM raw.titanic").fetchone()[0]
        checks.append({
            "name": "raw.titanic >= 800 lignes",
            "passed": count >= 800,
            "value": count,
        })

        # Check 2 : pas de NULL sur PassengerId
        nulls = conn.execute(
            'SELECT COUNT(*) FROM raw.titanic WHERE "PassengerId" IS NULL'
        ).fetchone()[0]
        checks.append({
            "name": "raw.titanic.PassengerId no nulls",
            "passed": nulls == 0,
            "value": nulls,
        })

        # Check 3 : staging.stg_titanic existe et a des données
        try:
            stg_count = conn.execute(
                "SELECT COUNT(*) FROM staging.stg_titanic"
            ).fetchone()[0]
            checks.append({
                "name": "staging.stg_titanic non vide",
                "passed": stg_count > 0,
                "value": stg_count,
            })
        except Exception:
            checks.append({
                "name": "staging.stg_titanic existe",
                "passed": False,
                "value": "table absente",
            })

        # Check 4 : raw.countries existe (si ingestion API)
        try:
            countries = conn.execute(
                "SELECT COUNT(*) FROM raw.countries"
            ).fetchone()[0]
            checks.append({
                "name": "raw.countries non vide",
                "passed": countries > 0,
                "value": countries,
            })
        except Exception:
            checks.append({
                "name": "raw.countries existe",
                "passed": False,
                "value": "table absente (run make flow-api first)",
            })

    finally:
        conn.close()

    # Résumé
    passed = sum(1 for c in checks if c["passed"])
    total = len(checks)
    all_ok = passed == total

    for c in checks:
        icon = "✅" if c["passed"] else "❌"
        logger.info(f"  {icon} {c['name']} (valeur: {c['value']})")

    logger.info(f"{'✅' if all_ok else '⚠️'} Qualité : {passed}/{total} checks OK")

    return {
        "status": "SUCCESS" if all_ok else "PARTIAL",
        "passed": passed,
        "total": total,
        "checks": checks,
    }


# ─── Flow principal ─────────────────────────────────────────

@flow(name="master-data-pipeline", log_prints=True)
def master_pipeline(
    run_api: bool = True,
    run_report: bool = True,
    weather_start: str = "2026-02-03",
    weather_end: str = "2026-02-10",
) -> dict:
    """
    Pipeline quotidien : Ingestion → Transformation → Qualité → Agent → Rapport.

    Args:
        run_api: Inclure l'ingestion API (REST Countries + Open-Meteo).
        run_report: Générer le rapport automatique NAO.
        weather_start: Date début météo.
        weather_end: Date fin météo.

    Returns:
        Résumé complet de l'exécution.
    """
    start_time = time.time()

    print("=" * 60)
    print("  MASTER DATA PIPELINE")
    print("  Ingestion → dbt → Qualité → NAO → Rapport")
    print("=" * 60)

    result = {"status": "SUCCESS", "steps": {}, "errors": []}

    # ── ÉTAPE 1 : Ingestion APIs ─────────────────────────────
    if run_api:
        print("\n📦 ÉTAPE 1/7 : Ingestion des APIs")

        countries = ingest_countries()
        result["steps"]["countries"] = countries
        if "FAILED" in str(countries.get("status", "")):
            result["errors"].append(f"countries: {countries.get('status')}")

        weather = ingest_weather(weather_start, weather_end)
        result["steps"]["weather"] = weather
        if "FAILED" in str(weather.get("status", "")):
            result["errors"].append(f"weather: {weather.get('status')}")
    else:
        print("\n⏭️  ÉTAPE 1/7 : Ingestion APIs - SKIP")
        result["steps"]["api"] = "SKIPPED"

    # ── ÉTAPE 2 : dbt run ────────────────────────────────────
    print("\n🏗️  ÉTAPE 2/7 : dbt run (staging + analytics)")
    dbt_run = dbt_run_models()
    result["steps"]["dbt_run"] = dbt_run

    if dbt_run["status"] == "FAILED":
        result["status"] = "PARTIAL"
        result["errors"].append("dbt run failed")

    # ── ÉTAPE 3 : dbt test ───────────────────────────────────
    print("\n🧪 ÉTAPE 3/7 : dbt test (quality SQL)")
    dbt_test = dbt_run_tests()
    result["steps"]["dbt_test"] = dbt_test

    if dbt_test["status"] == "FAILED":
        result["status"] = "PARTIAL"
        result["errors"].append("dbt test failed")

    # ── ÉTAPE 4 : Checks qualité custom ──────────────────────
    print("\n🔍 ÉTAPE 4/7 : Checks de qualité custom")
    quality = custom_quality_checks()
    result["steps"]["quality"] = quality

    if quality["status"] != "SUCCESS":
        result["status"] = "PARTIAL"

    # ── ÉTAPE 5 : Notifier NAO ───────────────────────────────
    print("\n📝 ÉTAPE 5/7 : Mise à jour status NAO")
    from tasks.nao_tasks import notify_data_updated
    nao_updated = notify_data_updated()
    result["steps"]["nao_status"] = "SUCCESS" if nao_updated else "FAILED"

    # ── ÉTAPE 6 : Rapport automatique ────────────────────────
    if run_report:
        print("\n📊 ÉTAPE 6/7 : Génération du rapport NAO")
        try:
            from flows.nao_integration_flow import nao_daily_report
            report_result = nao_daily_report()
            result["steps"]["report"] = {
                "status": "SUCCESS",
                "stats": report_result.get("stats", {}),
                "file": report_result.get("file", ""),
            }
        except Exception as e:
            print(f"   ⚠️  Rapport échoué : {e}")
            result["steps"]["report"] = {"status": f"FAILED: {e}"}
            result["errors"].append(f"report: {e}")
    else:
        print("\n⏭️  ÉTAPE 6/7 : Rapport NAO - SKIP")
        result["steps"]["report"] = "SKIPPED"

    # ── ÉTAPE 7 : Notification finale ────────────────────────
    print("\n📬 ÉTAPE 7/7 : Notification finale")
    duration = time.time() - start_time

    from tasks.notification_tasks import send_pipeline_summary, log_pipeline_metrics

    # Déterminer le statut final
    if result["errors"]:
        result["status"] = "PARTIAL" if result["status"] != "FAILED" else "FAILED"

    send_pipeline_summary(
        pipeline_name="master-data-pipeline",
        status=result["status"],
        details=result["steps"],
        report_path=result["steps"].get("report", {}).get("file"),
    )

    log_pipeline_metrics(
        pipeline_name="master-data-pipeline",
        status=result["status"],
        duration_seconds=duration,
        steps=result["steps"],
        errors=result["errors"],
    )

    # ── Résumé final ─────────────────────────────────────────
    print(f"\n{'=' * 60}")
    print(f"  RÉSUMÉ MASTER PIPELINE ({duration:.1f}s)")
    print(f"{'=' * 60}")
    for step, info in result["steps"].items():
        if isinstance(info, dict):
            s = info.get("status", "?")
        else:
            s = info
        print(f"  {step:15} : {s}")
    print(f"  {'STATUT':15} : {result['status']}")
    if result["errors"]:
        print(f"  Erreurs : {len(result['errors'])}")
        for err in result["errors"]:
            print(f"    - {err}")
    print(f"{'=' * 60}")

    return result


# ─── Point d'entrée ──────────────────────────────────────────
if __name__ == "__main__":
    skip_api = "--skip-api" in sys.argv
    skip_report = "--skip-report" in sys.argv

    master_pipeline(
        run_api=not skip_api,
        run_report=not skip_report,
    )
