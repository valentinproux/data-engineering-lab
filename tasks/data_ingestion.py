"""
Tasks d'ingestion de données
===============================
Tâches Prefect pour télécharger des données et les charger dans DuckDB.

Usage dans un flow :
    from tasks.data_ingestion import download_csv, load_to_duckdb

    @flow
    def my_flow():
        df = download_csv("https://example.com/data.csv")
        count = load_to_duckdb(df, "raw.my_table")
"""

import duckdb
import pandas as pd
from pathlib import Path
from prefect import task, get_run_logger

# ─── Configuration ───────────────────────────────────────────
DB_PATH = str(Path(__file__).resolve().parent.parent / "data" / "warehouse.duckdb")


@task(name="download-csv", retries=3, retry_delay_seconds=10)
def download_csv(url: str, sep: str = ",") -> pd.DataFrame:
    """
    Télécharger un fichier CSV depuis une URL.

    Args:
        url: URL du fichier CSV à télécharger.
        sep: Séparateur de colonnes (défaut: virgule).

    Returns:
        DataFrame pandas avec les données.

    Raises:
        Exception: Si le téléchargement ou le parsing échoue.
    """
    logger = get_run_logger()
    logger.info(f"📥 Téléchargement depuis {url}")

    try:
        df = pd.read_csv(url, sep=sep)
        logger.info(f"✅ Téléchargé : {len(df)} lignes, {len(df.columns)} colonnes")
        logger.info(f"   Colonnes : {list(df.columns)}")
        return df

    except Exception as e:
        logger.error(f"❌ Erreur téléchargement : {e}")
        raise


@task(name="load-to-duckdb", retries=2, retry_delay_seconds=5)
def load_to_duckdb(
    df: pd.DataFrame,
    table_name: str,
    if_exists: str = "replace",
) -> int:
    """
    Charger un DataFrame dans une table DuckDB.

    Args:
        df: DataFrame à charger.
        table_name: Nom complet de la table (ex: "raw.my_table").
        if_exists: Comportement si la table existe ("replace" ou "append").

    Returns:
        Nombre de lignes chargées.

    Raises:
        duckdb.IOException: Si la base est verrouillée.
        Exception: Pour toute autre erreur.
    """
    logger = get_run_logger()
    logger.info(f"💾 Chargement de {len(df)} lignes dans {table_name}")

    try:
        conn = duckdb.connect(DB_PATH)

        # Créer le schéma si nécessaire
        schema = table_name.split(".")[0]
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")

        # Enregistrer et insérer
        conn.register("df_temp", df)
        if if_exists == "replace":
            conn.execute(f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM df_temp")
        elif if_exists == "append":
            # Créer la table si elle n'existe pas, puis insérer
            try:
                conn.execute(f"INSERT INTO {table_name} SELECT * FROM df_temp")
            except duckdb.CatalogException:
                conn.execute(f"CREATE TABLE {table_name} AS SELECT * FROM df_temp")

        # Vérifier
        count = conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
        conn.close()

        logger.info(f"✅ {count} lignes dans {table_name}")
        return count

    except duckdb.IOException as e:
        if "Conflicting lock" in str(e):
            logger.error("❌ Base DuckDB verrouillée ! Ferme DBeaver et réessaye.")
        raise
    except Exception as e:
        logger.error(f"❌ Erreur chargement : {e}")
        raise


@task(name="load-csv-file")
def load_csv_file(file_path: str, sep: str = ",") -> pd.DataFrame:
    """
    Lire un fichier CSV local.

    Args:
        file_path: Chemin vers le fichier CSV.
        sep: Séparateur de colonnes.

    Returns:
        DataFrame pandas.
    """
    logger = get_run_logger()
    logger.info(f"📄 Lecture de {file_path}")

    try:
        df = pd.read_csv(file_path, sep=sep)
        logger.info(f"✅ {len(df)} lignes lues depuis {file_path}")
        return df

    except FileNotFoundError:
        logger.error(f"❌ Fichier introuvable : {file_path}")
        raise
    except Exception as e:
        logger.error(f"❌ Erreur lecture : {e}")
        raise
