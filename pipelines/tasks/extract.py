"""
Tâches d'extraction : vérification et chargement des données sources.
"""

from prefect import task, get_run_logger
from pipelines.config import get_connection


@task(name="check-source-data", retries=2, retry_delay_seconds=5)
def check_source_data() -> dict:
    """
    Vérifier que les données sources sont disponibles et valides.

    Returns:
        Dictionnaire avec les métadonnées de la source :
        {rows, columns, tables, schemas}
    """
    logger = get_run_logger()
    conn = get_connection(read_only=True)

    try:
        # Lister les schémas
        schemas = conn.execute("""
            SELECT schema_name
            FROM information_schema.schemata
            WHERE schema_name NOT IN ('information_schema', 'pg_catalog')
            ORDER BY schema_name
        """).fetchall()
        schema_names = [s[0] for s in schemas]
        logger.info(f"Schémas trouvés : {schema_names}")

        # Lister les tables
        tables = conn.execute("""
            SELECT table_schema, table_name
            FROM information_schema.tables
            WHERE table_schema NOT IN ('information_schema', 'pg_catalog')
            ORDER BY table_schema, table_name
        """).fetchall()
        logger.info(f"Tables trouvées : {len(tables)}")
        for schema, table in tables:
            count = conn.execute(f'SELECT COUNT(*) FROM "{schema}"."{table}"').fetchone()[0]
            logger.info(f"  {schema}.{table} : {count} lignes")

        # Vérifier raw.titanic spécifiquement
        raw_count = conn.execute("SELECT COUNT(*) FROM raw.titanic").fetchone()[0]
        raw_columns = conn.execute("""
            SELECT COUNT(*)
            FROM information_schema.columns
            WHERE table_schema = 'raw' AND table_name = 'titanic'
        """).fetchone()[0]

        if raw_count == 0:
            raise ValueError("La table raw.titanic est vide !")

        logger.info(f"Source raw.titanic : {raw_count} lignes, {raw_columns} colonnes")

        return {
            "rows": raw_count,
            "columns": raw_columns,
            "schemas": schema_names,
            "table_count": len(tables),
        }
    finally:
        conn.close()
