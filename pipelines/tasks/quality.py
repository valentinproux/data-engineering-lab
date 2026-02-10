"""
Tâches de qualité des données : vérifications multi-couches.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from prefect import task, get_run_logger
from pipelines.config import get_connection


# ──────────────────────────────────────────────────────────────
# Modèle de résultat
# ──────────────────────────────────────────────────────────────
@dataclass
class QualityResult:
    """Résultat d'un test de qualité unitaire."""
    check_name: str
    table: str
    passed: bool
    details: str
    severity: str = "error"  # "error" | "warning"
    checked_at: str = field(default_factory=lambda: datetime.now().isoformat())


def _log_result(logger, result: QualityResult):
    """Log un résultat avec un format cohérent."""
    icon = "PASS" if result.passed else ("FAIL" if result.severity == "error" else "WARN")
    logger.info(f"[{icon}] {result.table} | {result.check_name} : {result.details}")


# ──────────────────────────────────────────────────────────────
# Tests sur raw.titanic
# ──────────────────────────────────────────────────────────────
@task(name="quality-completeness", retries=1)
def check_completeness() -> list[QualityResult]:
    """Vérifier la complétude des colonnes critiques (pas de NULL inattendu)."""
    logger = get_run_logger()
    conn = get_connection(read_only=True)
    results = []

    try:
        # Colonnes et leur tolérance max en % de NULL
        expectations = {
            "PassengerId": 0,
            "Name": 0,
            "Survived": 0,
            "Pclass": 0,
            "Sex": 0,
            "Age": 25,        # ~20 % de NULL attendu
            "Fare": 0,
            "Embarked": 1,    # 2 NULL sur 891
            "Cabin": 80,      # beaucoup de NULL attendu
        }

        total = conn.execute("SELECT COUNT(*) FROM raw.titanic").fetchone()[0]

        for col, max_null_pct in expectations.items():
            null_count = conn.execute(
                f'SELECT COUNT(*) - COUNT("{col}") FROM raw.titanic'
            ).fetchone()[0]
            null_pct = round(null_count / total * 100, 2)

            r = QualityResult(
                check_name=f"completeness_{col.lower()}",
                table="raw.titanic",
                passed=null_pct <= max_null_pct,
                details=f"{col}: {null_pct}% NULL ({null_count}/{total}), seuil: {max_null_pct}%",
                severity="error" if max_null_pct == 0 else "warning",
            )
            results.append(r)
            _log_result(logger, r)

        return results
    finally:
        conn.close()


@task(name="quality-uniqueness", retries=1)
def check_uniqueness() -> list[QualityResult]:
    """Vérifier l'unicité des identifiants à chaque couche."""
    logger = get_run_logger()
    conn = get_connection(read_only=True)
    results = []

    try:
        # raw.titanic.PassengerId
        dupes = conn.execute(
            "SELECT COUNT(*) - COUNT(DISTINCT PassengerId) FROM raw.titanic"
        ).fetchone()[0]
        results.append(QualityResult(
            check_name="unique_passenger_id",
            table="raw.titanic",
            passed=dupes == 0,
            details=f"Doublons PassengerId: {dupes}",
        ))

        # staging (si existe)
        try:
            dupes_stg = conn.execute(
                "SELECT COUNT(*) - COUNT(DISTINCT passenger_id) FROM staging.stg_titanic"
            ).fetchone()[0]
            results.append(QualityResult(
                check_name="unique_passenger_id",
                table="staging.stg_titanic",
                passed=dupes_stg == 0,
                details=f"Doublons passenger_id: {dupes_stg}",
            ))
        except Exception:
            logger.info("staging.stg_titanic n'existe pas encore — skip uniqueness")

        for r in results:
            _log_result(logger, r)
        return results
    finally:
        conn.close()


@task(name="quality-validity", retries=1)
def check_validity() -> list[QualityResult]:
    """Vérifier que les valeurs sont dans les domaines attendus."""
    logger = get_run_logger()
    conn = get_connection(read_only=True)
    results = []

    try:
        checks = [
            ("valid_survived",   "Survived IN (0,1)",
             "SELECT COUNT(*) FROM raw.titanic WHERE Survived NOT IN (0, 1)"),
            ("valid_pclass",     "Pclass IN (1,2,3)",
             "SELECT COUNT(*) FROM raw.titanic WHERE Pclass NOT IN (1, 2, 3)"),
            ("valid_sex",        "Sex IN (male,female)",
             "SELECT COUNT(*) FROM raw.titanic WHERE Sex NOT IN ('male','female')"),
            ("valid_age_range",  "Age entre 0 et 120",
             "SELECT COUNT(*) FROM raw.titanic WHERE Age < 0 OR Age > 120"),
            ("valid_fare",       "Fare >= 0",
             "SELECT COUNT(*) FROM raw.titanic WHERE Fare < 0"),
            ("valid_embarked",   "Embarked IN (S,C,Q)",
             "SELECT COUNT(*) FROM raw.titanic WHERE Embarked NOT IN ('S','C','Q') AND Embarked IS NOT NULL"),
            ("valid_sibsp",      "SibSp >= 0",
             "SELECT COUNT(*) FROM raw.titanic WHERE SibSp < 0"),
            ("valid_parch",      "Parch >= 0",
             "SELECT COUNT(*) FROM raw.titanic WHERE Parch < 0"),
        ]

        for name, description, query in checks:
            violations = conn.execute(query).fetchone()[0]
            r = QualityResult(
                check_name=name,
                table="raw.titanic",
                passed=violations == 0,
                details=f"{description} — {violations} violation(s)",
            )
            results.append(r)
            _log_result(logger, r)

        return results
    finally:
        conn.close()


@task(name="quality-row-counts", retries=1)
def check_row_counts() -> list[QualityResult]:
    """Vérifier la cohérence du nombre de lignes entre couches."""
    logger = get_run_logger()
    conn = get_connection(read_only=True)
    results = []

    try:
        raw_count = conn.execute("SELECT COUNT(*) FROM raw.titanic").fetchone()[0]

        # raw doit avoir 891 lignes
        results.append(QualityResult(
            check_name="row_count_expected",
            table="raw.titanic",
            passed=raw_count == 891,
            details=f"{raw_count} lignes (attendu: 891)",
        ))

        # staging vs raw
        try:
            stg_count = conn.execute(
                "SELECT COUNT(*) FROM staging.stg_titanic"
            ).fetchone()[0]
            results.append(QualityResult(
                check_name="row_count_staging_vs_raw",
                table="staging.stg_titanic",
                passed=stg_count == raw_count,
                details=f"staging={stg_count}, raw={raw_count}",
            ))
        except Exception:
            logger.info("staging.stg_titanic n'existe pas encore — skip row count")

        # analytics (somme cohérente)
        try:
            analytics_tables = conn.execute("""
                SELECT table_name FROM information_schema.tables
                WHERE table_schema = 'analytics'
            """).fetchall()
            for (table_name,) in analytics_tables:
                a_count = conn.execute(
                    f"SELECT COUNT(*) FROM analytics.{table_name}"
                ).fetchone()[0]
                results.append(QualityResult(
                    check_name=f"row_count_non_empty",
                    table=f"analytics.{table_name}",
                    passed=a_count > 0,
                    details=f"{a_count} lignes",
                    severity="warning",
                ))
        except Exception:
            pass

        for r in results:
            _log_result(logger, r)
        return results
    finally:
        conn.close()


# ──────────────────────────────────────────────────────────────
# Tests sur staging.stg_titanic
# ──────────────────────────────────────────────────────────────
@task(name="quality-staging", retries=1)
def check_staging_quality() -> list[QualityResult]:
    """
    Tests de qualité spécifiques à la couche staging.

    Vérifie que les transformations ont été correctement appliquées :
    - Aucun NULL sur les champs imputés
    - Valeurs standardisées (gender, embarkation_port, title_group)
    - Cohérence des calculs (family_size)
    """
    logger = get_run_logger()
    conn = get_connection(read_only=True)
    results = []

    try:
        conn.execute("SELECT 1 FROM staging.stg_titanic LIMIT 1")
    except Exception:
        logger.warning("staging.stg_titanic n'existe pas — skip staging quality checks")
        return results

    try:
        checks = [
            ("no_null_age", "Aucun âge NULL après imputation",
             "SELECT COUNT(*) FROM staging.stg_titanic WHERE age IS NULL"),
            ("no_null_gender", "Aucun gender NULL",
             "SELECT COUNT(*) FROM staging.stg_titanic WHERE gender IS NULL"),
            ("no_null_port", "Aucun embarkation_port NULL",
             "SELECT COUNT(*) FROM staging.stg_titanic WHERE embarkation_port IS NULL"),
            ("valid_gender", "gender IN (M, F)",
             "SELECT COUNT(*) FROM staging.stg_titanic WHERE gender NOT IN ('M','F')"),
            ("valid_port", "embarkation_port IN (S, C, Q)",
             "SELECT COUNT(*) FROM staging.stg_titanic WHERE embarkation_port NOT IN ('S','C','Q')"),
            ("valid_title_group", "title_group dans valeurs attendues",
             "SELECT COUNT(*) FROM staging.stg_titanic WHERE title_group NOT IN ('Mr','Mrs','Miss','Master','Other')"),
            ("family_size_calc", "family_size = siblings_spouses + parents_children",
             "SELECT COUNT(*) FROM staging.stg_titanic WHERE family_size != siblings_spouses + parents_children"),
            ("age_range_imputed", "Âges imputés entre 0 et 80",
             "SELECT COUNT(*) FROM staging.stg_titanic WHERE age_was_imputed AND (age < 0 OR age > 80)"),
        ]

        for name, description, query in checks:
            violations = conn.execute(query).fetchone()[0]
            r = QualityResult(
                check_name=name,
                table="staging.stg_titanic",
                passed=violations == 0,
                details=f"{description} — {violations} violation(s)",
            )
            results.append(r)
            _log_result(logger, r)

        return results
    finally:
        conn.close()
