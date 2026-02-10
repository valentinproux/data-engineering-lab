"""
Configuration des fixtures pytest pour les tests.
"""

import duckdb
import pytest
import os
import sys

DB_PATH = os.path.join(os.path.dirname(__file__), '..', 'data', 'warehouse.duckdb')
DB_PATH = os.path.abspath(DB_PATH)


def _connect_duckdb(read_only=True):
    """Se connecter à DuckDB avec gestion du conflit de verrou."""
    try:
        return duckdb.connect(DB_PATH, read_only=read_only)
    except duckdb.IOException as e:
        msg = str(e)
        if "Conflicting lock" in msg:
            print(
                "\n╔══════════════════════════════════════════════════════════╗\n"
                "║  ERREUR : La base DuckDB est verrouillée !              ║\n"
                "║                                                          ║\n"
                "║  Un autre programme (DBeaver, CLI duckdb, etc.) utilise  ║\n"
                "║  le fichier warehouse.duckdb.                            ║\n"
                "║                                                          ║\n"
                "║  → Ferme DBeaver ou déconnecte la base, puis réessaye.  ║\n"
                "╚══════════════════════════════════════════════════════════╝\n",
                file=sys.stderr,
            )
        raise


@pytest.fixture(scope="session")
def db_connection():
    """Connexion DuckDB en lecture seule pour les tests."""
    conn = _connect_duckdb(read_only=True)
    yield conn
    conn.close()


@pytest.fixture(scope="session")
def raw_titanic(db_connection):
    """DataFrame pandas de raw.titanic."""
    return db_connection.execute("SELECT * FROM raw.titanic").fetchdf()


@pytest.fixture(scope="session")
def staging_titanic(db_connection):
    """DataFrame de staging.stg_titanic (si elle existe)."""
    try:
        return db_connection.execute("SELECT * FROM staging.stg_titanic").fetchdf()
    except Exception:
        pytest.skip("staging.stg_titanic n'existe pas. Exécuter d'abord le pipeline ETL.")
