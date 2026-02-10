"""
01 - Explorer les données avec Python + DuckDB
================================================
Ce script montre comment explorer des données avec DuckDB depuis Python,
en utilisant à la fois pandas et polars.
"""

import duckdb
import pandas as pd
import os
import sys

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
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


def main():
    print("=" * 60)
    print("  EXPLORATION DES DONNÉES - DuckDB + Python")
    print("=" * 60)

    # Connexion en lecture seule pour l'exploration
    conn = connect_duckdb(read_only=True)

    # ----- 1. Vue d'ensemble de la base -----
    print("\n📦 Schémas disponibles :")
    schemas = conn.execute("""
        SELECT schema_name 
        FROM information_schema.schemata 
        WHERE schema_name NOT IN ('information_schema', 'pg_catalog')
        ORDER BY schema_name
    """).fetchdf()
    print(schemas.to_string(index=False))

    # ----- 2. Lister les tables -----
    print("\n📋 Tables disponibles :")
    tables = conn.execute("""
        SELECT table_schema, table_name, 
               (SELECT COUNT(*) FROM information_schema.columns c 
                WHERE c.table_schema = t.table_schema 
                AND c.table_name = t.table_name) as nb_columns
        FROM information_schema.tables t
        WHERE table_schema NOT IN ('information_schema', 'pg_catalog')
        ORDER BY table_schema, table_name
    """).fetchdf()
    print(tables.to_string(index=False))

    # ----- 3. Structure de raw.titanic -----
    print("\n🔍 Structure de raw.titanic :")
    columns = conn.execute("""
        SELECT column_name, data_type, is_nullable
        FROM information_schema.columns
        WHERE table_schema = 'raw' AND table_name = 'titanic'
        ORDER BY ordinal_position
    """).fetchdf()
    print(columns.to_string(index=False))

    # ----- 4. Statistiques descriptives avec pandas -----
    print("\n📊 Statistiques descriptives (pandas) :")
    df = conn.execute("SELECT * FROM raw.titanic").fetchdf()
    print(f"   Shape: {df.shape}")
    print(f"   Mémoire: {df.memory_usage(deep=True).sum() / 1024:.1f} KB")
    print()
    print(df.describe().round(2))

    # ----- 5. Valeurs manquantes -----
    print("\n❓ Valeurs manquantes :")
    missing = df.isnull().sum()
    missing_pct = (missing / len(df) * 100).round(1)
    missing_report = pd.DataFrame({
        'manquantes': missing,
        'pourcentage': missing_pct
    })
    print(missing_report[missing_report['manquantes'] > 0])

    # ----- 6. Distribution des variables catégorielles -----
    print("\n📈 Distributions :")
    for col in ['Survived', 'Pclass', 'Sex', 'Embarked']:
        print(f"\n  {col}:")
        dist = df[col].value_counts()
        for val, count in dist.items():
            pct = count / len(df) * 100
            bar = "█" * int(pct / 2)
            print(f"    {str(val):>10s} : {count:4d} ({pct:5.1f}%) {bar}")

    # ----- 7. Requête analytique directe -----
    print("\n🎯 Taux de survie par classe et sexe :")
    analysis = conn.execute("""
        SELECT 
            Pclass,
            Sex,
            COUNT(*) AS n,
            ROUND(AVG(Survived) * 100, 1) AS survival_pct
        FROM raw.titanic
        GROUP BY Pclass, Sex
        ORDER BY Pclass, Sex
    """).fetchdf()
    print(analysis.to_string(index=False))

    # ----- 8. Corrélations -----
    print("\n🔗 Corrélations avec Survived :")
    numeric_cols = ['Survived', 'Pclass', 'Age', 'SibSp', 'Parch', 'Fare']
    correlations = df[numeric_cols].corr()['Survived'].drop('Survived').sort_values(ascending=False)
    for col, corr in correlations.items():
        direction = "↑" if corr > 0 else "↓"
        print(f"   {col:>8s} : {corr:+.3f} {direction}")

    conn.close()
    print("\n✅ Exploration terminée !")


if __name__ == "__main__":
    main()
