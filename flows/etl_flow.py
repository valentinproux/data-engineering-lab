"""
ETL Flow - Pipeline ETL simple avec Prefect
=============================================
Ce flow lit les données brutes de raw.titanic, applique une transformation
(ajout d'une colonne de test), et sauvegarde dans staging.titanic_test.

C'est le flow le plus simple pour comprendre Prefect :
    - @task  = une unité de travail (une fonction)
    - @flow  = un pipeline qui enchaîne les tasks
    - logger = pour tracer ce qui se passe

Usage :
    python flows/etl_flow.py
"""

import duckdb
import pandas as pd
from pathlib import Path
from prefect import flow, task, get_run_logger

# ─── Configuration ───────────────────────────────────────────
DB_PATH = str(Path(__file__).resolve().parent.parent / "data" / "warehouse.duckdb")


# ─── Tasks ───────────────────────────────────────────────────

@task(name="read-raw-data", retries=2, retry_delay_seconds=5)
def read_raw_data(table: str = "raw.titanic") -> pd.DataFrame:
    """
    Lire les données brutes depuis DuckDB.

    Args:
        table: Nom complet de la table (schema.table).

    Returns:
        DataFrame pandas avec les données brutes.
    """
    logger = get_run_logger()
    logger.info(f"Lecture de {table} depuis {DB_PATH}")

    try:
        conn = duckdb.connect(DB_PATH, read_only=True)
        df = conn.execute(f"SELECT * FROM {table}").fetchdf()
        conn.close()

        logger.info(f"✅ {len(df)} lignes lues, {len(df.columns)} colonnes")
        logger.info(f"   Colonnes : {list(df.columns)}")
        return df

    except duckdb.IOException as e:
        if "Conflicting lock" in str(e):
            logger.error("❌ Base DuckDB verrouillée ! Ferme DBeaver et réessaye.")
        raise
    except Exception as e:
        logger.error(f"❌ Erreur lecture : {e}")
        raise


@task(name="transform-data")
def transform_data(df: pd.DataFrame) -> pd.DataFrame:
    """
    Appliquer des transformations sur les données.

    Transformations :
        - Ajout colonne 'age_group' (catégorisation de l'âge)
        - Ajout colonne 'family_size' (SibSp + Parch)
        - Ajout colonne 'is_alone' (True si pas de famille)
        - Ajout colonne '_processed_by' (tag de traçabilité)

    Args:
        df: DataFrame brut à transformer.

    Returns:
        DataFrame transformé.
    """
    logger = get_run_logger()
    logger.info(f"Transformation de {len(df)} lignes...")

    # Copie pour ne pas modifier l'original
    result = df.copy()

    # Catégoriser l'âge
    result["age_group"] = pd.cut(
        result["Age"],
        bins=[0, 12, 18, 35, 60, 100],
        labels=["Child", "Teenager", "Young_Adult", "Adult", "Senior"],
        right=False,
    )
    logger.info("   + Colonne 'age_group' ajoutée")

    # Taille de la famille
    result["family_size"] = result["SibSp"] + result["Parch"]
    logger.info("   + Colonne 'family_size' ajoutée")

    # Voyage seul ?
    result["is_alone"] = result["family_size"] == 0
    logger.info("   + Colonne 'is_alone' ajoutée")

    # Tag de traçabilité
    result["_processed_by"] = "prefect_etl_flow"
    logger.info("   + Colonne '_processed_by' ajoutée")

    logger.info(f"✅ Transformation terminée : {len(result.columns)} colonnes")
    return result


@task(name="save-to-staging")
def save_to_staging(df: pd.DataFrame, table: str = "staging.titanic_test") -> int:
    """
    Sauvegarder le DataFrame transformé dans DuckDB.

    Args:
        df: DataFrame à sauvegarder.
        table: Nom de la table de destination (schema.table).

    Returns:
        Nombre de lignes insérées.
    """
    logger = get_run_logger()
    logger.info(f"Sauvegarde dans {table}...")

    try:
        conn = duckdb.connect(DB_PATH)
        schema = table.split(".")[0]
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")

        # Enregistrer le DataFrame et créer/remplacer la table
        conn.register("df_to_save", df)
        conn.execute(f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM df_to_save")

        # Vérifier
        count = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        conn.close()

        logger.info(f"✅ {count} lignes sauvegardées dans {table}")
        return count

    except duckdb.IOException as e:
        if "Conflicting lock" in str(e):
            logger.error("❌ Base DuckDB verrouillée ! Ferme DBeaver et réessaye.")
        raise
    except Exception as e:
        logger.error(f"❌ Erreur sauvegarde : {e}")
        raise


# ─── Flow ────────────────────────────────────────────────────

@flow(name="etl-flow", log_prints=True)
def etl_flow(
    source_table: str = "raw.titanic",
    target_table: str = "staging.titanic_test",
) -> dict:
    """
    Pipeline ETL simple : Read → Transform → Save.

    Args:
        source_table: Table source à lire.
        target_table: Table de destination.

    Returns:
        Résumé de l'exécution {source_rows, target_rows, status}.
    """
    print("=" * 60)
    print("  ETL FLOW - Read → Transform → Save")
    print("=" * 60)

    # Étape 1 : Lecture
    raw_df = read_raw_data(table=source_table)

    # Étape 2 : Transformation
    transformed_df = transform_data(raw_df)

    # Étape 3 : Sauvegarde
    saved_count = save_to_staging(transformed_df, table=target_table)

    # Résumé
    result = {
        "source_rows": len(raw_df),
        "target_rows": saved_count,
        "columns_added": ["age_group", "family_size", "is_alone", "_processed_by"],
        "status": "SUCCESS",
    }

    print("\n" + "=" * 60)
    print("  RÉSUMÉ")
    print("=" * 60)
    print(f"  Source       : {source_table} ({result['source_rows']} lignes)")
    print(f"  Destination  : {target_table} ({result['target_rows']} lignes)")
    print(f"  Colonnes +   : {result['columns_added']}")
    print(f"  Statut       : {result['status']}")
    print("=" * 60)

    return result


# ─── Point d'entrée ──────────────────────────────────────────
if __name__ == "__main__":
    etl_flow()
