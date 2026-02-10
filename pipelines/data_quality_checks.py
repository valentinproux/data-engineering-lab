"""
Flow Qualité : vérifications complètes des données
====================================================
Exécute tous les tests de qualité sur toutes les couches du warehouse.

Exécution :
    python -m pipelines.data_quality_checks

Vérifie :
    - Complétude (pas de NULL inattendus)
    - Unicité (pas de doublons)
    - Validité (valeurs dans les domaines attendus)
    - Cohérence (nombre de lignes entre couches)
    - Qualité staging (transformations correctes)
"""

from __future__ import annotations

from prefect import flow

from pipelines.config import banner
from pipelines.tasks.quality import (
    QualityResult,
    check_completeness,
    check_uniqueness,
    check_validity,
    check_row_counts,
    check_staging_quality,
)


def _build_report(all_results: list[list[QualityResult]]) -> dict:
    """Construire un rapport consolidé depuis les résultats de tous les checks."""
    checks = [c for group in all_results for c in group]

    total = len(checks)
    passed = sum(1 for c in checks if c.passed)
    failed_errors = [c for c in checks if not c.passed and c.severity == "error"]
    failed_warnings = [c for c in checks if not c.passed and c.severity == "warning"]

    return {
        "total_checks": total,
        "passed": passed,
        "failed_errors": len(failed_errors),
        "failed_warnings": len(failed_warnings),
        "pass_rate": round(passed / total * 100, 1) if total > 0 else 0,
        "errors": [
            {"name": c.check_name, "table": c.table, "details": c.details}
            for c in failed_errors
        ],
        "warnings": [
            {"name": c.check_name, "table": c.table, "details": c.details}
            for c in failed_warnings
        ],
        "all_passed": len(failed_errors) == 0,
    }


@flow(name="data-quality-pipeline", log_prints=True)
def quality_pipeline() -> dict:
    """
    Pipeline de vérification de qualité sur toutes les couches.

    Returns:
        Rapport consolidé avec les comptages et les détails des échecs.
    """
    print(banner("DATA QUALITY — Vérifications complètes"))

    # ── Exécuter tous les tests ──────────────────────────────
    completeness = check_completeness()
    uniqueness = check_uniqueness()
    validity = check_validity()
    row_counts = check_row_counts()
    staging = check_staging_quality()

    # ── Rapport ──────────────────────────────────────────────
    report = _build_report([completeness, uniqueness, validity, row_counts, staging])

    print("\n" + "=" * 60)
    print("  RAPPORT DE QUALITÉ")
    print("=" * 60)
    print(f"  Tests exécutés   : {report['total_checks']}")
    print(f"  Tests passés     : {report['passed']}")
    print(f"  Erreurs          : {report['failed_errors']}")
    print(f"  Avertissements   : {report['failed_warnings']}")
    print(f"  Taux de succès   : {report['pass_rate']}%")

    if report["errors"]:
        print("\n  ERREURS :")
        for e in report["errors"]:
            print(f"    [{e['table']}] {e['name']}: {e['details']}")

    if report["warnings"]:
        print("\n  AVERTISSEMENTS :")
        for w in report["warnings"]:
            print(f"    [{w['table']}] {w['name']}: {w['details']}")

    status = "PASS" if report["all_passed"] else "FAIL"
    print(f"\n  Statut global    : {status}")
    print("=" * 60)

    return report


if __name__ == "__main__":
    quality_pipeline()
