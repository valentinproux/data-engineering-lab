"""
03 - Requêtes analytiques et export de résultats
=================================================
Ce script montre comment exécuter des analyses complexes et 
exporter les résultats dans différents formats.

Prérequis : Exécuter d'abord 02_transform_data.py
"""

import duckdb
import pandas as pd
import os
import sys
import json
from datetime import datetime

DB_PATH = os.path.join(os.path.dirname(__file__), '..', 'data', 'warehouse.duckdb')
DB_PATH = os.path.abspath(DB_PATH)


def connect_duckdb(read_only=True):
    """Se connecter à DuckDB avec gestion du conflit de verrou."""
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

EXPORT_DIR = os.path.join(os.path.dirname(__file__), '..', 'data', 'exports')
EXPORT_DIR = os.path.abspath(EXPORT_DIR)


def ensure_export_dir():
    """Créer le dossier d'exports s'il n'existe pas."""
    os.makedirs(EXPORT_DIR, exist_ok=True)


def analysis_survival_deep_dive(conn: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Analyse approfondie de la survie."""
    print("\n📊 Analyse approfondie de la survie")
    print("-" * 50)

    result = conn.execute("""
        SELECT 
            ticket_class,
            gender,
            CASE 
                WHEN age < 12 THEN 'Enfant'
                WHEN age < 18 THEN 'Ado'
                WHEN age < 60 THEN 'Adulte'
                ELSE 'Senior'
            END AS tranche_age,
            COUNT(*) AS n,
            SUM(CASE WHEN survived THEN 1 ELSE 0 END) AS survivants,
            ROUND(AVG(CASE WHEN survived THEN 1.0 ELSE 0.0 END) * 100, 1) AS taux_survie,
            ROUND(AVG(fare_amount), 2) AS tarif_moyen
        FROM staging.stg_titanic
        GROUP BY ALL
        HAVING COUNT(*) >= 3
        ORDER BY taux_survie DESC
    """).fetchdf()

    print(result.to_string(index=False))
    return result


def analysis_fare_distribution(conn: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Analyse de la distribution des tarifs."""
    print("\n💰 Distribution des tarifs par classe")
    print("-" * 50)

    result = conn.execute("""
        SELECT 
            ticket_class,
            COUNT(*) AS n,
            ROUND(MIN(fare_amount), 2) AS min,
            ROUND(QUANTILE_CONT(fare_amount, 0.25), 2) AS q1,
            ROUND(MEDIAN(fare_amount), 2) AS median,
            ROUND(AVG(fare_amount), 2) AS mean,
            ROUND(QUANTILE_CONT(fare_amount, 0.75), 2) AS q3,
            ROUND(MAX(fare_amount), 2) AS max,
            ROUND(STDDEV(fare_amount), 2) AS std
        FROM staging.stg_titanic
        GROUP BY ticket_class
        ORDER BY ticket_class
    """).fetchdf()

    print(result.to_string(index=False))
    return result


def analysis_family_impact(conn: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Impact de la taille de la famille sur la survie."""
    print("\n👨‍👩‍👧‍👦 Impact de la famille sur la survie")
    print("-" * 50)

    result = conn.execute("""
        SELECT 
            family_size,
            COUNT(*) AS n,
            ROUND(AVG(CASE WHEN survived THEN 1.0 ELSE 0.0 END) * 100, 1) AS taux_survie,
            ROUND(AVG(age), 1) AS age_moyen,
            ROUND(AVG(fare_amount), 2) AS tarif_moyen,
            STRING_AGG(DISTINCT gender, ', ') AS genres
        FROM staging.stg_titanic
        GROUP BY family_size
        ORDER BY family_size
    """).fetchdf()

    print(result.to_string(index=False))
    return result


def analysis_cabin_deck(conn: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Analyse par pont de cabine."""
    print("\n🚢 Taux de survie par pont de cabine")
    print("-" * 50)

    result = conn.execute("""
        SELECT 
            cabin_deck,
            COUNT(*) AS n,
            ROUND(AVG(CASE WHEN survived THEN 1.0 ELSE 0.0 END) * 100, 1) AS taux_survie,
            ROUND(AVG(fare_amount), 2) AS tarif_moyen,
            ROUND(AVG(age), 1) AS age_moyen
        FROM staging.stg_titanic
        GROUP BY cabin_deck
        ORDER BY 
            CASE cabin_deck WHEN 'Unknown' THEN 'ZZZ' ELSE cabin_deck END
    """).fetchdf()

    print(result.to_string(index=False))
    return result


def export_results(results: dict):
    """Exporter les résultats dans différents formats."""
    ensure_export_dir()
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    # Export CSV
    for name, df in results.items():
        csv_path = os.path.join(EXPORT_DIR, f"{name}.csv")
        df.to_csv(csv_path, index=False)
        print(f"  📄 {csv_path}")

    # Export JSON résumé
    summary = {
        'generated_at': timestamp,
        'analyses': {
            name: {
                'rows': len(df),
                'columns': list(df.columns)
            }
            for name, df in results.items()
        }
    }
    json_path = os.path.join(EXPORT_DIR, "analysis_summary.json")
    with open(json_path, 'w') as f:
        json.dump(summary, f, indent=2)
    print(f"  📄 {json_path}")


def main():
    print("=" * 60)
    print("  ANALYSES AVANCÉES - Data Engineering Lab")
    print("=" * 60)

    conn = connect_duckdb(read_only=True)

    try:
        results = {
            'survival_deep_dive': analysis_survival_deep_dive(conn),
            'fare_distribution': analysis_fare_distribution(conn),
            'family_impact': analysis_family_impact(conn),
            'cabin_deck_analysis': analysis_cabin_deck(conn),
        }

        print("\n📦 Export des résultats...")
        export_results(results)
        print("\n✅ Analyses terminées et exportées !")

    except Exception as e:
        print(f"\n❌ Erreur : {e}")
        print("💡 As-tu exécuté 02_transform_data.py d'abord ?")
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
