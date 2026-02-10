"""
Tâches de transformation : construction des couches staging et analytics.
"""

from prefect import task, get_run_logger
from pipelines.config import get_connection


@task(name="build-staging", retries=1)
def build_staging() -> int:
    """
    Construire la couche staging à partir des données brutes.

    Transformations :
        - Renommage en snake_case
        - Extraction du titre du nom
        - Imputation de l'âge par médiane du titre
        - Standardisation genre (M/F), port (S par défaut)
        - Calcul taille famille, pont cabine

    Returns:
        Nombre de lignes créées dans staging.stg_titanic.
    """
    logger = get_run_logger()
    conn = get_connection()

    try:
        conn.execute("CREATE SCHEMA IF NOT EXISTS staging")

        conn.execute("""
            CREATE OR REPLACE TABLE staging.stg_titanic AS

            WITH source AS (
                SELECT * FROM raw.titanic
            ),

            title_age_medians AS (
                SELECT
                    REGEXP_EXTRACT(Name, ', ([A-Za-z]+)\\.', 1) AS title,
                    MEDIAN(Age) AS median_age
                FROM source
                WHERE Age IS NOT NULL
                GROUP BY title
            )

            SELECT
                s.PassengerId                                     AS passenger_id,
                TRIM(s.Name)                                      AS full_name,
                REGEXP_EXTRACT(s.Name, ', ([A-Za-z]+)\\.', 1)     AS title,
                CASE
                    WHEN REGEXP_EXTRACT(s.Name, ', ([A-Za-z]+)\\.', 1)
                         IN ('Mr','Mrs','Miss','Master')
                        THEN REGEXP_EXTRACT(s.Name, ', ([A-Za-z]+)\\.', 1)
                    WHEN REGEXP_EXTRACT(s.Name, ', ([A-Za-z]+)\\.', 1)
                         IN ('Mme','Ms','Lady','Countess')
                        THEN 'Mrs'
                    WHEN REGEXP_EXTRACT(s.Name, ', ([A-Za-z]+)\\.', 1) = 'Mlle'
                        THEN 'Miss'
                    ELSE 'Other'
                END                                               AS title_group,
                CASE s.Sex WHEN 'male' THEN 'M' ELSE 'F' END    AS gender,
                COALESCE(s.Age, tam.median_age)                   AS age,
                s.Age IS NULL                                     AS age_was_imputed,
                s.Pclass                                          AS ticket_class,
                ROUND(s.Fare, 2)                                  AS fare_amount,
                COALESCE(s.Embarked, 'S')                         AS embarkation_port,
                s.SibSp                                           AS siblings_spouses,
                s.Parch                                           AS parents_children,
                s.SibSp + s.Parch                                 AS family_size,
                s.Ticket                                          AS ticket_number,
                s.Cabin                                           AS cabin_number,
                s.Cabin IS NOT NULL                               AS has_cabin,
                CASE
                    WHEN s.Cabin IS NOT NULL THEN LEFT(s.Cabin, 1)
                    ELSE 'Unknown'
                END                                               AS cabin_deck,
                s.Survived::BOOLEAN                               AS survived,
                CURRENT_TIMESTAMP                                 AS _loaded_at
            FROM source s
            LEFT JOIN title_age_medians tam
                ON REGEXP_EXTRACT(s.Name, ', ([A-Za-z]+)\\.', 1) = tam.title
        """)

        count = conn.execute("SELECT COUNT(*) FROM staging.stg_titanic").fetchone()[0]
        logger.info(f"staging.stg_titanic : {count} lignes")
        return count
    finally:
        conn.close()


@task(name="build-analytics", retries=1)
def build_analytics() -> dict:
    """
    Construire les tables de la couche analytics.

    Returns:
        Dictionnaire {nom_table: nb_lignes}.
    """
    logger = get_run_logger()
    conn = get_connection()

    analytics_models = {
        "survival_by_class": """
            CREATE OR REPLACE TABLE analytics.survival_by_class AS
            SELECT
                ticket_class,
                COUNT(*)                                                    AS total_passengers,
                SUM(CASE WHEN survived THEN 1 ELSE 0 END)                  AS survivors,
                SUM(CASE WHEN NOT survived THEN 1 ELSE 0 END)              AS non_survivors,
                ROUND(AVG(CASE WHEN survived THEN 1.0 ELSE 0.0 END)*100,1) AS survival_rate_pct,
                ROUND(AVG(age), 1)                                          AS avg_age,
                ROUND(AVG(fare_amount), 2)                                  AS avg_fare,
                ROUND(AVG(family_size), 1)                                  AS avg_family_size
            FROM staging.stg_titanic
            GROUP BY ticket_class
            ORDER BY ticket_class
        """,
        "passenger_demographics": """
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
                COUNT(*)                                                    AS passenger_count,
                ROUND(AVG(CASE WHEN survived THEN 1.0 ELSE 0.0 END)*100,1) AS survival_rate_pct,
                ROUND(AVG(fare_amount), 2)                                  AS avg_fare,
                ROUND(AVG(family_size), 1)                                  AS avg_family_size
            FROM staging.stg_titanic
            GROUP BY age_group, gender, ticket_class
            ORDER BY age_group, gender, ticket_class
        """,
        "survival_by_title": """
            CREATE OR REPLACE TABLE analytics.survival_by_title AS
            SELECT
                title_group,
                gender,
                COUNT(*)                                                    AS passenger_count,
                ROUND(AVG(age), 1)                                          AS avg_age,
                ROUND(MIN(age), 1)                                          AS min_age,
                ROUND(MAX(age), 1)                                          AS max_age,
                ROUND(AVG(CASE WHEN survived THEN 1.0 ELSE 0.0 END)*100,1) AS survival_rate_pct,
                SUM(CASE WHEN age_was_imputed THEN 1 ELSE 0 END)           AS imputed_ages
            FROM staging.stg_titanic
            GROUP BY title_group, gender
            ORDER BY passenger_count DESC
        """,
        "family_analysis": """
            CREATE OR REPLACE TABLE analytics.family_analysis AS
            SELECT
                CASE
                    WHEN family_size = 0 THEN 'Solo'
                    WHEN family_size = 1 THEN 'Couple'
                    WHEN family_size <= 3 THEN 'Small Family'
                    ELSE 'Large Family'
                END AS family_type,
                ticket_class,
                COUNT(*)                                                    AS passenger_count,
                ROUND(AVG(CASE WHEN survived THEN 1.0 ELSE 0.0 END)*100,1) AS survival_rate_pct,
                ROUND(AVG(fare_amount), 2)                                  AS avg_fare,
                ROUND(AVG(age), 1)                                          AS avg_age
            FROM staging.stg_titanic
            GROUP BY family_type, ticket_class
            ORDER BY family_type, ticket_class
        """,
    }

    try:
        conn.execute("CREATE SCHEMA IF NOT EXISTS analytics")

        counts = {}
        for name, sql in analytics_models.items():
            conn.execute(sql)
            count = conn.execute(f"SELECT COUNT(*) FROM analytics.{name}").fetchone()[0]
            counts[name] = count
            logger.info(f"analytics.{name} : {count} lignes")

        return counts
    finally:
        conn.close()
