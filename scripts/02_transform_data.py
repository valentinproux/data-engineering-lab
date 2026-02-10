"""
02 - Transformer les données : Pipeline ETL Python
====================================================
Ce script implémente un pipeline de transformation complet :
  raw.titanic → staging.stg_titanic → analytics.*

C'est l'équivalent Python de ce que fait dbt.
"""

import duckdb
import os
import sys
from datetime import datetime

DB_PATH = os.path.join(os.path.dirname(__file__), '..', 'data', 'warehouse.duckdb')
DB_PATH = os.path.abspath(DB_PATH)


def connect_duckdb(read_only=False):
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


def log(message: str):
    """Log avec timestamp."""
    ts = datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {message}")


def create_schemas(conn: duckdb.DuckDBPyConnection):
    """Créer les schémas nécessaires."""
    for schema in ['raw', 'staging', 'analytics']:
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    log("Schémas créés : raw, staging, analytics")


def build_staging(conn: duckdb.DuckDBPyConnection):
    """
    Étape STAGING : Nettoyer et standardiser les données brutes.
    
    Transformations appliquées :
    - Renommage des colonnes en snake_case
    - Extraction du titre du nom
    - Imputation de l'âge par la médiane du titre
    - Standardisation du genre (M/F)
    - Remplacement des ports manquants
    - Calcul de la taille de la famille
    """
    log("Construction de staging.stg_titanic...")

    conn.execute("""
        CREATE OR REPLACE TABLE staging.stg_titanic AS
        
        WITH source AS (
            SELECT * FROM raw.titanic
        ),
        
        -- Extraire les titres et calculer les médianes d'âge par titre
        title_ages AS (
            SELECT 
                REGEXP_EXTRACT(Name, ', ([A-Za-z]+)\\.', 1) AS title,
                MEDIAN(Age) AS median_age
            FROM source
            WHERE Age IS NOT NULL
            GROUP BY title
        ),
        
        -- Transformation principale
        cleaned AS (
            SELECT 
                s.PassengerId AS passenger_id,
                TRIM(s.Name) AS full_name,
                REGEXP_EXTRACT(s.Name, ', ([A-Za-z]+)\\.', 1) AS title,
                -- Regrouper les titres rares
                CASE 
                    WHEN REGEXP_EXTRACT(s.Name, ', ([A-Za-z]+)\\.', 1) IN ('Mr', 'Mrs', 'Miss', 'Master') 
                        THEN REGEXP_EXTRACT(s.Name, ', ([A-Za-z]+)\\.', 1)
                    WHEN REGEXP_EXTRACT(s.Name, ', ([A-Za-z]+)\\.', 1) IN ('Mme', 'Ms', 'Lady', 'Countess') 
                        THEN 'Mrs'
                    WHEN REGEXP_EXTRACT(s.Name, ', ([A-Za-z]+)\\.', 1) IN ('Mlle') 
                        THEN 'Miss'
                    ELSE 'Other'
                END AS title_group,
                CASE s.Sex WHEN 'male' THEN 'M' ELSE 'F' END AS gender,
                -- Imputer l'âge avec la médiane du titre
                COALESCE(s.Age, ta.median_age) AS age,
                s.Age IS NULL AS age_was_imputed,
                s.Pclass AS ticket_class,
                ROUND(s.Fare, 2) AS fare_amount,
                COALESCE(s.Embarked, 'S') AS embarkation_port,
                s.SibSp AS siblings_spouses,
                s.Parch AS parents_children,
                s.SibSp + s.Parch AS family_size,
                s.Ticket AS ticket_number,
                s.Cabin AS cabin_number,
                s.Cabin IS NOT NULL AS has_cabin,
                CASE 
                    WHEN s.Cabin IS NOT NULL THEN LEFT(s.Cabin, 1)
                    ELSE 'Unknown'
                END AS cabin_deck,
                s.Survived::BOOLEAN AS survived,
                -- Métadonnées de transformation
                CURRENT_TIMESTAMP AS _loaded_at
            FROM source s
            LEFT JOIN title_ages ta 
                ON REGEXP_EXTRACT(s.Name, ', ([A-Za-z]+)\\.', 1) = ta.title
        )
        
        SELECT * FROM cleaned
    """)

    count = conn.execute("SELECT COUNT(*) FROM staging.stg_titanic").fetchone()[0]
    log(f"staging.stg_titanic créée : {count} lignes")


def build_analytics(conn: duckdb.DuckDBPyConnection):
    """
    Étape ANALYTICS : Créer les tables analytiques métier.
    """

    # ----- Table 1 : Survie par classe -----
    log("Construction de analytics.survival_by_class...")
    conn.execute("""
        CREATE OR REPLACE TABLE analytics.survival_by_class AS
        SELECT 
            ticket_class,
            COUNT(*) AS total_passengers,
            SUM(CASE WHEN survived THEN 1 ELSE 0 END) AS survivors,
            SUM(CASE WHEN NOT survived THEN 1 ELSE 0 END) AS non_survivors,
            ROUND(AVG(CASE WHEN survived THEN 1.0 ELSE 0.0 END) * 100, 1) AS survival_rate_pct,
            ROUND(AVG(age), 1) AS avg_age,
            ROUND(AVG(fare_amount), 2) AS avg_fare,
            ROUND(AVG(family_size), 1) AS avg_family_size
        FROM staging.stg_titanic
        GROUP BY ticket_class
        ORDER BY ticket_class
    """)

    # ----- Table 2 : Démographie des passagers -----
    log("Construction de analytics.passenger_demographics...")
    conn.execute("""
        CREATE OR REPLACE TABLE analytics.passenger_demographics AS
        SELECT 
            CASE 
                WHEN age < 12 THEN '01_Child'
                WHEN age < 18 THEN '02_Teenager'
                WHEN age < 35 THEN '03_Young_Adult'
                WHEN age < 60 THEN '04_Adult'
                ELSE '05_Senior'
            END AS age_group,
            gender,
            ticket_class,
            COUNT(*) AS passenger_count,
            ROUND(AVG(CASE WHEN survived THEN 1.0 ELSE 0.0 END) * 100, 1) AS survival_rate_pct,
            ROUND(AVG(fare_amount), 2) AS avg_fare,
            ROUND(AVG(family_size), 1) AS avg_family_size
        FROM staging.stg_titanic
        GROUP BY age_group, gender, ticket_class
        ORDER BY age_group, gender, ticket_class
    """)

    # ----- Table 3 : Analyse par titre -----
    log("Construction de analytics.survival_by_title...")
    conn.execute("""
        CREATE OR REPLACE TABLE analytics.survival_by_title AS
        SELECT 
            title_group,
            gender,
            COUNT(*) AS passenger_count,
            ROUND(AVG(age), 1) AS avg_age,
            ROUND(MIN(age), 1) AS min_age,
            ROUND(MAX(age), 1) AS max_age,
            ROUND(AVG(CASE WHEN survived THEN 1.0 ELSE 0.0 END) * 100, 1) AS survival_rate_pct,
            SUM(CASE WHEN age_was_imputed THEN 1 ELSE 0 END) AS imputed_ages
        FROM staging.stg_titanic
        GROUP BY title_group, gender
        ORDER BY passenger_count DESC
    """)

    # ----- Table 4 : Analyse des familles -----
    log("Construction de analytics.family_analysis...")
    conn.execute("""
        CREATE OR REPLACE TABLE analytics.family_analysis AS
        SELECT 
            CASE 
                WHEN family_size = 0 THEN 'Solo'
                WHEN family_size = 1 THEN 'Couple'
                WHEN family_size <= 3 THEN 'Small Family'
                ELSE 'Large Family'
            END AS family_type,
            ticket_class,
            COUNT(*) AS passenger_count,
            ROUND(AVG(CASE WHEN survived THEN 1.0 ELSE 0.0 END) * 100, 1) AS survival_rate_pct,
            ROUND(AVG(fare_amount), 2) AS avg_fare
        FROM staging.stg_titanic
        GROUP BY family_type, ticket_class
        ORDER BY family_type, ticket_class
    """)

    log("Tables analytics créées avec succès")


def validate_results(conn: duckdb.DuckDBPyConnection):
    """Valider les résultats du pipeline."""
    log("Validation des résultats...")

    # Vérifier le nombre de lignes
    raw_count = conn.execute("SELECT COUNT(*) FROM raw.titanic").fetchone()[0]
    stg_count = conn.execute("SELECT COUNT(*) FROM staging.stg_titanic").fetchone()[0]

    assert raw_count == stg_count, f"Perte de lignes ! raw={raw_count}, staging={stg_count}"
    log(f"✅ Pas de perte de lignes : {raw_count} → {stg_count}")

    # Vérifier pas de NULL sur les champs imputés
    null_ages = conn.execute(
        "SELECT COUNT(*) FROM staging.stg_titanic WHERE age IS NULL"
    ).fetchone()[0]
    assert null_ages == 0, f"Il reste {null_ages} âges NULL après imputation"
    log("✅ Aucun âge NULL après imputation")

    # Vérifier les tables analytics
    analytics_tables = conn.execute("""
        SELECT table_name 
        FROM information_schema.tables 
        WHERE table_schema = 'analytics'
        ORDER BY table_name
    """).fetchdf()
    log(f"✅ {len(analytics_tables)} tables analytics créées")

    # Résumé
    print("\n" + "=" * 60)
    print("  RÉSUMÉ DU PIPELINE")
    print("=" * 60)
    for _, row in analytics_tables.iterrows():
        table = row['table_name']
        count = conn.execute(
            f"SELECT COUNT(*) FROM analytics.{table}"
        ).fetchone()[0]
        print(f"  analytics.{table:30s} → {count:4d} lignes")


def main():
    print("=" * 60)
    print("  PIPELINE ETL - raw → staging → analytics")
    print("=" * 60)

    conn = connect_duckdb()

    try:
        create_schemas(conn)
        build_staging(conn)
        build_analytics(conn)
        validate_results(conn)
        log("\n🎉 Pipeline exécuté avec succès !")
    except Exception as e:
        log(f"\n❌ Erreur dans le pipeline : {e}")
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
