"""
Flow dbt : exécution des modèles dbt depuis Prefect
=====================================================
Orchestre dbt run + dbt test en un seul flow Prefect.

Exécution :
    python -m pipelines.dbt_pipeline

Options :
    - Mode complet : dbt run + dbt test
    - Mode sélectif : ne construire que certains modèles
    - Full refresh : reconstruction totale
"""

from __future__ import annotations

from typing import Optional
from prefect import flow

from pipelines.config import banner
from pipelines.tasks.dbt import run_dbt_command


@flow(name="dbt-pipeline", log_prints=True)
def dbt_pipeline(
    select: Optional[str] = None,
    full_refresh: bool = False,
    skip_tests: bool = False,
) -> dict:
    """
    Exécuter les modèles dbt et les tests.

    Args:
        select: Sélecteur dbt (ex: "stg_titanic+", "tag:daily").
                None = tous les modèles.
        full_refresh: Si True, reconstruit les tables depuis zéro.
        skip_tests: Si True, ne lance pas dbt test après le run.

    Returns:
        Résumé avec le statut de chaque étape.
    """
    print(banner("PIPELINE DBT — Transformations SQL"))

    results = {}

    # ── 1. dbt run ───────────────────────────────────────────
    run_result = run_dbt_command(
        command="run",
        select=select,
        full_refresh=full_refresh,
    )
    results["run"] = run_result

    if not run_result["success"]:
        print("\n  dbt run a échoué — arrêt du pipeline.")
        results["status"] = "FAIL"
        return results

    # ── 2. dbt test ──────────────────────────────────────────
    if not skip_tests:
        test_result = run_dbt_command(
            command="test",
            select=select,
        )
        results["test"] = test_result

        if not test_result["success"]:
            print("\n  dbt test a échoué — certains tests ne passent pas.")
            results["status"] = "WARN"
            return results

    # ── Résumé ───────────────────────────────────────────────
    results["status"] = "PASS"

    print("\n" + "=" * 60)
    print("  RÉSUMÉ DU PIPELINE DBT")
    print("=" * 60)
    print(f"  dbt run     : {'OK' if run_result['success'] else 'FAIL'}")
    if "test" in results:
        print(f"  dbt test    : {'OK' if results['test']['success'] else 'FAIL'}")
    if select:
        print(f"  Sélection   : {select}")
    if full_refresh:
        print(f"  Full refresh: OUI")
    print(f"  Statut      : {results['status']}")
    print("=" * 60)

    return results


@flow(name="dbt-build", log_prints=True)
def dbt_build(select: Optional[str] = None) -> dict:
    """
    Raccourci pour dbt build (= run + test en une commande).
    """
    print(banner("DBT BUILD"))

    result = run_dbt_command(command="build", select=select)

    print(f"\n  Statut : {'PASS' if result['success'] else 'FAIL'}")
    return result


if __name__ == "__main__":
    dbt_pipeline()
