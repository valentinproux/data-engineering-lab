"""
Tasks de vérification de qualité des données
===============================================
Tâches Prefect pour vérifier la qualité des données dans DuckDB.

Usage dans un flow :
    from tasks.quality_checks import check_row_count, check_nulls, check_duplicates

    @flow
    def my_flow():
        ok_rows = check_row_count("raw.titanic", expected_min=800)
        ok_nulls = check_nulls("raw.titanic", "PassengerId")
        ok_dupes = check_duplicates("raw.titanic", "PassengerId")
"""

import duckdb
from pathlib import Path
from prefect import task, get_run_logger

# ─── Configuration ───────────────────────────────────────────
DB_PATH = str(Path(__file__).resolve().parent.parent / "data" / "warehouse.duckdb")


def _get_connection(read_only: bool = True) -> duckdb.DuckDBPyConnection:
    """Ouvrir une connexion DuckDB."""
    try:
        return duckdb.connect(DB_PATH, read_only=read_only)
    except duckdb.IOException as e:
        if "Conflicting lock" in str(e):
            raise RuntimeError(
                "Base DuckDB verrouillée ! Ferme DBeaver et réessaye."
            ) from e
        raise


@task(name="check-row-count")
def check_row_count(table: str, expected_min: int) -> bool:
    """
    Vérifier que la table a au moins 'expected_min' lignes.

    Args:
        table: Nom complet de la table (ex: "raw.titanic").
        expected_min: Nombre minimum de lignes attendu.

    Returns:
        True si le check passe, False sinon.
    """
    logger = get_run_logger()
    conn = _get_connection()

    try:
        count = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        passed = count >= expected_min

        if passed:
            logger.info(f"✅ row_count({table}) : {count} >= {expected_min}")
        else:
            logger.error(f"❌ row_count({table}) : {count} < {expected_min}")

        return passed
    except Exception as e:
        logger.error(f"❌ row_count({table}) : erreur - {e}")
        return False
    finally:
        conn.close()


@task(name="check-nulls")
def check_nulls(table: str, column: str) -> bool:
    """
    Vérifier qu'une colonne ne contient aucune valeur NULL.

    Args:
        table: Nom complet de la table.
        column: Nom de la colonne à vérifier.

    Returns:
        True si aucun NULL, False sinon.
    """
    logger = get_run_logger()
    conn = _get_connection()

    try:
        null_count = conn.execute(
            f'SELECT COUNT(*) FROM {table} WHERE "{column}" IS NULL'
        ).fetchone()[0]
        total = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        passed = null_count == 0

        if passed:
            logger.info(f"✅ no_nulls({table}.{column}) : 0 NULL sur {total} lignes")
        else:
            pct = round(null_count / total * 100, 1) if total > 0 else 0
            logger.error(
                f"❌ no_nulls({table}.{column}) : {null_count} NULL "
                f"sur {total} lignes ({pct}%)"
            )

        return passed
    except Exception as e:
        logger.error(f"❌ no_nulls({table}.{column}) : erreur - {e}")
        return False
    finally:
        conn.close()


@task(name="check-duplicates")
def check_duplicates(table: str, column: str) -> bool:
    """
    Vérifier qu'une colonne ne contient aucun doublon.

    Args:
        table: Nom complet de la table.
        column: Nom de la colonne à vérifier.

    Returns:
        True si aucun doublon, False sinon.
    """
    logger = get_run_logger()
    conn = _get_connection()

    try:
        total = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        distinct = conn.execute(
            f'SELECT COUNT(DISTINCT "{column}") FROM {table}'
        ).fetchone()[0]
        duplicates = total - distinct
        passed = duplicates == 0

        if passed:
            logger.info(
                f"✅ no_dupes({table}.{column}) : {distinct} valeurs uniques, 0 doublon"
            )
        else:
            logger.error(
                f"❌ no_dupes({table}.{column}) : {duplicates} doublon(s) "
                f"({total} total, {distinct} distinct)"
            )

        return passed
    except Exception as e:
        logger.error(f"❌ no_dupes({table}.{column}) : erreur - {e}")
        return False
    finally:
        conn.close()


@task(name="check-accepted-values")
def check_accepted_values(table: str, column: str, accepted: list) -> bool:
    """
    Vérifier qu'une colonne ne contient que des valeurs autorisées.

    Args:
        table: Nom complet de la table.
        column: Nom de la colonne.
        accepted: Liste des valeurs autorisées.

    Returns:
        True si toutes les valeurs sont dans la liste, False sinon.
    """
    logger = get_run_logger()
    conn = _get_connection()

    try:
        values_str = ", ".join(f"'{v}'" if isinstance(v, str) else str(v) for v in accepted)
        invalid_count = conn.execute(
            f'SELECT COUNT(*) FROM {table} WHERE "{column}" NOT IN ({values_str}) '
            f'AND "{column}" IS NOT NULL'
        ).fetchone()[0]
        passed = invalid_count == 0

        if passed:
            logger.info(
                f"✅ accepted_values({table}.{column}) : "
                f"toutes les valeurs dans {accepted}"
            )
        else:
            logger.error(
                f"❌ accepted_values({table}.{column}) : "
                f"{invalid_count} valeur(s) hors de {accepted}"
            )

        return passed
    except Exception as e:
        logger.error(f"❌ accepted_values({table}.{column}) : erreur - {e}")
        return False
    finally:
        conn.close()
