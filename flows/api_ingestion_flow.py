"""
API Ingestion Flow - Pipeline d'ingestion depuis les APIs
============================================================
Flow Prefect qui orchestre l'ingestion des données externes :
    1. Fetch REST Countries → raw.countries
    2. Fetch Open-Meteo (3 ports) → raw.weather
    3. Run dbt (refresh staging + analytics)

Les tasks 1 et 2 sont parallélisables (pas de dépendance).

Usage :
    python flows/api_ingestion_flow.py

    # Seulement les pays
    python flows/api_ingestion_flow.py --countries-only

    # Seulement la météo
    python flows/api_ingestion_flow.py --weather-only
"""

import sys
import logging
from pathlib import Path
from typing import Optional

# Ajouter la racine du projet au path pour les imports de pipelines/
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from prefect import flow, task, get_run_logger

# ─── Configuration ───────────────────────────────────────────
DB_PATH = str(PROJECT_ROOT / "data" / "warehouse.duckdb")
DBT_PROJECT_DIR = str(PROJECT_ROOT / "dbt_project")
DBT_BIN = str(PROJECT_ROOT / ".venv" / "bin" / "dbt")

# Configurer le logging pour les modules API
logging.basicConfig(level=logging.INFO, format="%(name)s - %(message)s")


# ─── Tasks ───────────────────────────────────────────────────

@task(name="fetch-rest-countries", retries=2, retry_delay_seconds=10)
def fetch_rest_countries() -> dict:
    """
    Récupérer tous les pays depuis REST Countries et charger dans DuckDB.

    Returns:
        Résumé {table, row_count, status}.
    """
    logger = get_run_logger()
    logger.info("🌍 Fetch REST Countries API...")

    from pipelines.api_ingestion.rest_countries import RestCountriesAPI

    try:
        api = RestCountriesAPI()
        df = api.fetch_all_countries()
        count = api.load_to_duckdb(df, table="raw.countries")

        logger.info(f"✅ {count} pays chargés dans raw.countries")
        return {"table": "raw.countries", "row_count": count, "status": "SUCCESS"}

    except Exception as e:
        logger.error(f"❌ Erreur REST Countries : {e}")
        return {"table": "raw.countries", "row_count": 0, "status": f"FAILED: {e}"}


@task(name="fetch-open-meteo", retries=2, retry_delay_seconds=10)
def fetch_open_meteo(
    start_date: str = "2026-02-03",
    end_date: str = "2026-02-10",
) -> dict:
    """
    Récupérer la météo des ports du Titanic depuis Open-Meteo.

    Args:
        start_date: Date début (YYYY-MM-DD).
        end_date: Date fin (YYYY-MM-DD).

    Returns:
        Résumé {table, row_count, status}.
    """
    logger = get_run_logger()
    logger.info(f"🌤️  Fetch Open-Meteo API ({start_date} → {end_date})...")

    from pipelines.api_ingestion.open_meteo import OpenMeteoAPI

    try:
        api = OpenMeteoAPI()
        df = api.fetch_titanic_ports_weather(start_date, end_date)
        count = api.load_to_duckdb(df, table="raw.weather")

        logger.info(f"✅ {count} lignes météo chargées dans raw.weather")
        return {"table": "raw.weather", "row_count": count, "status": "SUCCESS"}

    except Exception as e:
        logger.error(f"❌ Erreur Open-Meteo : {e}")
        return {"table": "raw.weather", "row_count": 0, "status": f"FAILED: {e}"}


@task(name="run-dbt-refresh")
def run_dbt_refresh(select: Optional[str] = None) -> dict:
    """
    Exécuter dbt run + dbt test pour rafraîchir les modèles.

    Args:
        select: Sélecteur dbt optionnel (None = tous les modèles).

    Returns:
        Résumé {run_success, test_success, status}.
    """
    import subprocess

    logger = get_run_logger()

    # dbt run
    cmd_run = [DBT_BIN, "run"]
    if select:
        cmd_run.extend(["--select", select])
    label = select or "all models"
    logger.info(f"🏗️  dbt run ({label})...")

    result_run = subprocess.run(
        cmd_run, cwd=DBT_PROJECT_DIR, capture_output=True, text=True,
    )

    for line in result_run.stdout.strip().split("\n"):
        if line.strip():
            logger.info(f"  [dbt] {line}")

    if result_run.returncode != 0:
        logger.error("❌ dbt run a échoué")
        return {"run_success": False, "test_success": False, "status": "FAILED"}

    # dbt test
    cmd_test = [DBT_BIN, "test"]
    if select:
        cmd_test.extend(["--select", select])
    logger.info(f"🧪 dbt test ({label})...")

    result_test = subprocess.run(
        cmd_test, cwd=DBT_PROJECT_DIR, capture_output=True, text=True,
    )

    for line in result_test.stdout.strip().split("\n"):
        if line.strip():
            logger.info(f"  [dbt] {line}")

    test_ok = result_test.returncode == 0

    return {
        "run_success": True,
        "test_success": test_ok,
        "status": "SUCCESS" if test_ok else "PARTIAL",
    }


# ─── Flow ────────────────────────────────────────────────────

@flow(name="api-ingestion-flow", log_prints=True)
def api_ingestion_flow(
    fetch_countries: bool = True,
    fetch_weather: bool = True,
    run_dbt: bool = True,
    weather_start: str = "2026-02-03",
    weather_end: str = "2026-02-10",
) -> dict:
    """
    Pipeline d'ingestion API : Fetch → Load → dbt Refresh.

    Args:
        fetch_countries: Inclure REST Countries.
        fetch_weather: Inclure Open-Meteo.
        run_dbt: Exécuter dbt après l'ingestion.
        weather_start: Date début météo.
        weather_end: Date fin météo.

    Returns:
        Résumé complet de l'exécution.
    """
    print("=" * 60)
    print("  API INGESTION FLOW")
    print("  REST Countries + Open-Meteo → DuckDB → dbt")
    print("=" * 60)

    results = {"status": "SUCCESS", "steps": {}}

    # ── Étape 1 & 2 : Fetch des APIs (parallélisable) ──────
    # Prefect gère le parallélisme via les tasks concurrentes
    countries_future = None
    weather_future = None

    if fetch_countries:
        print("\n🌍 ÉTAPE 1 : Fetch REST Countries")
        countries_result = fetch_rest_countries()
        results["steps"]["countries"] = countries_result
        if "FAILED" in str(countries_result.get("status", "")):
            results["status"] = "PARTIAL"
    else:
        print("\n⏭️  ÉTAPE 1 : REST Countries - SKIP")

    if fetch_weather:
        print("\n🌤️  ÉTAPE 2 : Fetch Open-Meteo")
        weather_result = fetch_open_meteo(
            start_date=weather_start,
            end_date=weather_end,
        )
        results["steps"]["weather"] = weather_result
        if "FAILED" in str(weather_result.get("status", "")):
            results["status"] = "PARTIAL"
    else:
        print("\n⏭️  ÉTAPE 2 : Open-Meteo - SKIP")

    # ── Étape 3 : dbt refresh ──────────────────────────────
    if run_dbt:
        print("\n🏗️  ÉTAPE 3 : dbt refresh (staging + analytics)")
        dbt_result = run_dbt_refresh()
        results["steps"]["dbt"] = dbt_result
        if dbt_result["status"] != "SUCCESS":
            results["status"] = "PARTIAL"
    else:
        print("\n⏭️  ÉTAPE 3 : dbt - SKIP")

    # ── Résumé ─────────────────────────────────────────────
    print("\n" + "=" * 60)
    print("  RÉSUMÉ API INGESTION")
    print("=" * 60)
    for step, info in results["steps"].items():
        if isinstance(info, dict):
            status = info.get("status", "?")
            rows = info.get("row_count", "")
            detail = f" ({rows} lignes)" if rows else ""
            print(f"  {step:15} : {status}{detail}")
        else:
            print(f"  {step:15} : {info}")
    print(f"  {'TOTAL':15} : {results['status']}")
    print("=" * 60)

    return results


# ─── Point d'entrée ──────────────────────────────────────────
if __name__ == "__main__":
    countries_only = "--countries-only" in sys.argv
    weather_only = "--weather-only" in sys.argv
    no_dbt = "--no-dbt" in sys.argv

    api_ingestion_flow(
        fetch_countries=not weather_only,
        fetch_weather=not countries_only,
        run_dbt=not no_dbt,
    )
