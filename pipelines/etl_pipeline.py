"""
Flow ETL : raw → staging → analytics
======================================
Pipeline de transformation complet orchestré avec Prefect.

Exécution :
    python -m pipelines.etl_pipeline

Étapes :
    1. Vérifier les données sources (raw.titanic)
    2. Construire staging.stg_titanic (nettoyage, imputation)
    3. Construire les tables analytics (agrégations métier)
    4. Valider la cohérence entre les couches
"""

from prefect import flow

from pipelines.config import banner
from pipelines.tasks.extract import check_source_data
from pipelines.tasks.transform import build_staging, build_analytics
from pipelines.tasks.quality import check_staging_quality


@flow(name="etl-pipeline", log_prints=True)
def etl_pipeline(run_quality: bool = True) -> dict:
    """
    Pipeline ETL complet pour le dataset Titanic.

    Args:
        run_quality: Si True, exécute les vérifications de qualité post-staging.

    Returns:
        Résumé du pipeline avec les comptages et le statut.
    """
    print(banner("PIPELINE ETL — raw → staging → analytics"))

    # ── 1. Vérifier les sources ──────────────────────────────
    source_info = check_source_data()

    # ── 2. Construire le staging ─────────────────────────────
    staging_count = build_staging()

    # ── 3. Vérification post-staging (optionnel) ─────────────
    quality_results = []
    if run_quality:
        quality_results = check_staging_quality()

    # ── 4. Construire les analytics ──────────────────────────
    analytics_counts = build_analytics()

    # ── 5. Validation finale ─────────────────────────────────
    rows_match = source_info["rows"] == staging_count
    quality_ok = all(r.passed for r in quality_results) if quality_results else True

    # ── Résumé ───────────────────────────────────────────────
    total_analytics = sum(analytics_counts.values())
    status = "PASS" if (rows_match and quality_ok) else "FAIL"

    print("\n" + "=" * 60)
    print("  RÉSUMÉ DU PIPELINE ETL")
    print("=" * 60)
    print(f"  Source (raw)     : {source_info['rows']} lignes")
    print(f"  Staging          : {staging_count} lignes")
    print(f"  Lignes préservées: {'OUI' if rows_match else 'NON'}")
    print(f"  Analytics        : {total_analytics} lignes total")
    for name, count in analytics_counts.items():
        print(f"    └─ {name}: {count}")
    if quality_results:
        passed = sum(1 for r in quality_results if r.passed)
        print(f"  Qualité staging  : {passed}/{len(quality_results)} checks OK")
    print(f"  Statut global    : {status}")
    print("=" * 60)

    return {
        "status": status,
        "source_rows": source_info["rows"],
        "staging_rows": staging_count,
        "analytics_tables": analytics_counts,
        "quality_passed": quality_ok,
    }


if __name__ == "__main__":
    etl_pipeline()
