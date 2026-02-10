"""
Configuration partagée pour tous les pipelines.
================================================
Point central pour les chemins, paramètres et utilitaires communs.
"""

import duckdb
import os
import sys
from pathlib import Path
from datetime import datetime


# ──────────────────────────────────────────────────────────────
# Chemins du projet
# ──────────────────────────────────────────────────────────────
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = str(PROJECT_ROOT / "data" / "warehouse.duckdb")
DBT_PROJECT_DIR = str(PROJECT_ROOT / "dbt_project")
EXPORT_DIR = str(PROJECT_ROOT / "data" / "exports")
VENV_BIN = str(PROJECT_ROOT / ".venv" / "bin")


# ──────────────────────────────────────────────────────────────
# Connexion DuckDB
# ──────────────────────────────────────────────────────────────
def get_connection(read_only: bool = False) -> duckdb.DuckDBPyConnection:
    """
    Ouvrir une connexion DuckDB avec gestion propre du verrou.

    Args:
        read_only: True pour une connexion en lecture seule.

    Returns:
        Connexion DuckDB.

    Raises:
        duckdb.IOException: Si le fichier est verrouillé par un autre processus.
    """
    try:
        return duckdb.connect(DB_PATH, read_only=read_only)
    except duckdb.IOException as e:
        if "Conflicting lock" in str(e):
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


# ──────────────────────────────────────────────────────────────
# Utilitaires
# ──────────────────────────────────────────────────────────────
def timestamp() -> str:
    """Timestamp formaté pour les logs."""
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def banner(title: str) -> str:
    """Bannière formatée pour les résumés de pipeline."""
    width = 60
    return (
        "\n" + "=" * width + "\n"
        + f"  {title}".ljust(width) + "\n"
        + f"  {timestamp()}".ljust(width) + "\n"
        + "=" * width
    )
