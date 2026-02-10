"""
Flow Maître : orchestre tous les pipelines dans l'ordre
========================================================
C'est le point d'entrée principal pour exécuter le pipeline complet.

Exécution :
    python -m pipelines.master_pipeline

Séquence :
    1. Qualité des sources (raw)
    2. ETL Python (raw → staging → analytics)
    3. dbt (staging → analytics via SQL)
    4. Qualité post-transformation (staging + analytics)
    5. Rapport final

Options :
    --mode python  : Utiliser seulement le pipeline Python
    --mode dbt     : Utiliser seulement dbt pour les transformations
    --mode full    : Les deux (Python + dbt)
"""

from __future__ import annotations

import sys
from datetime import datetime

from prefect import flow

from pipelines.config import banner
from pipelines.tasks.extract import check_source_data
from pipelines.tasks.transform import build_staging, build_analytics
from pipelines.tasks.dbt import run_dbt_command
from pipelines.tasks.quality import (
    check_completeness,
    check_uniqueness,
    check_validity,
    check_row_counts,
    check_staging_quality,
)


@flow(name="master-pipeline", log_prints=True)
def master_pipeline(mode: str = "python") -> dict:
    """
    Pipeline maître qui orchestre l'ensemble du data warehouse.

    Args:
        mode: Mode de transformation.
              - "python" : ETL via scripts Python (défaut)
              - "dbt"    : Transformations via dbt
              - "full"   : Python staging + dbt analytics

    Returns:
        Rapport complet d'exécution.
    """
    start_time = datetime.now()
    print(banner(f"MASTER PIPELINE — mode: {mode}"))

    report = {
        "mode": mode,
        "started_at": start_time.isoformat(),
        "steps": {},
    }

    # ══════════════════════════════════════════════════════════
    # ÉTAPE 1 : Vérification des sources
    # ══════════════════════════════════════════════════════════
    print("\n── ÉTAPE 1/5 : Vérification des sources ────────────────")
    source_info = check_source_data()
    report["steps"]["source_check"] = {
        "rows": source_info["rows"],
        "columns": source_info["columns"],
    }

    # ══════════════════════════════════════════════════════════
    # ÉTAPE 2 : Qualité des données brutes
    # ══════════════════════════════════════════════════════════
    print("\n── ÉTAPE 2/5 : Qualité des données brutes ──────────────")
    completeness = check_completeness()
    uniqueness = check_uniqueness()
    validity = check_validity()

    raw_checks = [*completeness, *uniqueness, *validity]
    raw_errors = [c for c in raw_checks if not c.passed and c.severity == "error"]

    if raw_errors:
        print(f"\n  ⚠ {len(raw_errors)} erreur(s) de qualité sur les données brutes !")
        for e in raw_errors:
            print(f"    - {e.check_name}: {e.details}")
        print("  Le pipeline continue mais les résultats peuvent être impactés.")

    report["steps"]["raw_quality"] = {
        "total": len(raw_checks),
        "passed": sum(1 for c in raw_checks if c.passed),
        "errors": len(raw_errors),
    }

    # ══════════════════════════════════════════════════════════
    # ÉTAPE 3 : Transformations
    # ══════════════════════════════════════════════════════════
    print("\n── ÉTAPE 3/5 : Transformations ─────────────────────────")

    if mode in ("python", "full"):
        print("  → Mode Python : build_staging + build_analytics")
        staging_count = build_staging()
        analytics_counts = build_analytics()
        report["steps"]["python_etl"] = {
            "staging_rows": staging_count,
            "analytics": analytics_counts,
        }

    if mode in ("dbt", "full"):
        print("  → Mode dbt : dbt run")
        dbt_run_result = run_dbt_command(command="run")
        report["steps"]["dbt_run"] = {
            "success": dbt_run_result["success"],
            "return_code": dbt_run_result["return_code"],
        }

        if not dbt_run_result["success"]:
            print("  dbt run a échoué !")
            report["status"] = "FAIL"
            return report

    # ══════════════════════════════════════════════════════════
    # ÉTAPE 4 : Qualité post-transformation
    # ══════════════════════════════════════════════════════════
    print("\n── ÉTAPE 4/5 : Qualité post-transformation ─────────────")
    staging_quality = check_staging_quality()
    row_counts = check_row_counts()

    post_checks = [*staging_quality, *row_counts]
    post_errors = [c for c in post_checks if not c.passed and c.severity == "error"]

    report["steps"]["post_quality"] = {
        "total": len(post_checks),
        "passed": sum(1 for c in post_checks if c.passed),
        "errors": len(post_errors),
    }

    # ══════════════════════════════════════════════════════════
    # ÉTAPE 5 : Tests dbt (si mode dbt ou full)
    # ══════════════════════════════════════════════════════════
    if mode in ("dbt", "full"):
        print("\n── ÉTAPE 5/5 : Tests dbt ───────────────────────────────")
        dbt_test_result = run_dbt_command(command="test")
        report["steps"]["dbt_test"] = {
            "success": dbt_test_result["success"],
        }
    else:
        print("\n── ÉTAPE 5/5 : (skip dbt test — mode python) ──────────")

    # ══════════════════════════════════════════════════════════
    # RAPPORT FINAL
    # ══════════════════════════════════════════════════════════
    elapsed = (datetime.now() - start_time).total_seconds()
    has_errors = len(raw_errors) > 0 or len(post_errors) > 0
    dbt_ok = report["steps"].get("dbt_run", {}).get("success", True)
    status = "PASS" if (not has_errors and dbt_ok) else "FAIL"

    report["status"] = status
    report["elapsed_seconds"] = round(elapsed, 1)

    print("\n" + "=" * 60)
    print("  RAPPORT FINAL — MASTER PIPELINE")
    print("=" * 60)
    print(f"  Mode             : {mode}")
    print(f"  Durée            : {elapsed:.1f}s")
    print(f"  Source           : {source_info['rows']} lignes")

    if "python_etl" in report["steps"]:
        etl = report["steps"]["python_etl"]
        print(f"  Staging (Python) : {etl['staging_rows']} lignes")
        print(f"  Analytics        : {sum(etl['analytics'].values())} lignes")

    if "dbt_run" in report["steps"]:
        dbt_status = "OK" if report["steps"]["dbt_run"]["success"] else "FAIL"
        print(f"  dbt run          : {dbt_status}")

    if "dbt_test" in report["steps"]:
        dbt_test_status = "OK" if report["steps"]["dbt_test"]["success"] else "FAIL"
        print(f"  dbt test         : {dbt_test_status}")

    all_checks = raw_checks + post_checks
    total_ok = sum(1 for c in all_checks if c.passed)
    print(f"  Qualité          : {total_ok}/{len(all_checks)} checks OK")
    print(f"  Statut global    : {status}")
    print("=" * 60)

    return report


if __name__ == "__main__":
    # Permettre de passer le mode en argument : python -m pipelines.master_pipeline dbt
    mode = sys.argv[1] if len(sys.argv) > 1 else "python"
    if mode not in ("python", "dbt", "full"):
        print(f"Mode invalide: {mode}. Utiliser: python, dbt, full")
        sys.exit(1)
    master_pipeline(mode=mode)
