"""
Test API Ingestion - Vérification manuelle des APIs
=====================================================
Script pour tester chaque API individuellement, afficher les résultats
et vérifier que les données sont bien chargées dans DuckDB.

Usage :
    cd /Users/proux/Documents/projets/data-engineering-lab
    python examples/test_api_ingestion.py

Prérequis :
    1. source .venv/bin/activate
    2. pip install requests duckdb pandas
"""

import sys
import logging
from pathlib import Path

# Ajouter la racine du projet au path
project_root = str(Path(__file__).resolve().parent.parent)
sys.path.insert(0, project_root)

# Logging visible
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(name)s | %(message)s",
    datefmt="%H:%M:%S",
)

DB_PATH = str(Path(project_root) / "data" / "warehouse.duckdb")


def test_1_rest_countries():
    """
    Test 1 : REST Countries API.

    - Fetch tous les pays
    - Afficher un échantillon
    - Charger dans DuckDB
    - Vérifier en relisant
    """
    print("\n" + "=" * 60)
    print("  TEST 1 : REST Countries API")
    print("=" * 60)

    from pipelines.api_ingestion.rest_countries import RestCountriesAPI

    api = RestCountriesAPI()

    # Fetch
    print("\n--- Fetch all countries ---")
    df = api.fetch_all_countries()
    print(f"  {len(df)} pays récupérés")
    print(f"  Colonnes : {list(df.columns)}")

    # Aperçu
    print("\n--- Aperçu (5 premiers pays) ---")
    print(df[["country_name", "alpha2_code", "capital", "population", "region"]].head())

    # Pays spécifiques (ports Titanic)
    print("\n--- Pays des ports du Titanic ---")
    titanic_countries = df[df["alpha2_code"].isin(["GB", "FR", "IE"])]
    for _, row in titanic_countries.iterrows():
        print(f"  {row['alpha2_code']} | {row['country_name']:20} | "
              f"Pop: {row['population']:>12,} | Capital: {row['capital']}")

    # Charger dans DuckDB
    print("\n--- Chargement dans DuckDB ---")
    count = api.load_to_duckdb(df, table="raw.countries")
    print(f"  ✅ {count} lignes dans raw.countries")

    # Vérification
    print("\n--- Vérification (lecture DuckDB) ---")
    import duckdb
    conn = duckdb.connect(DB_PATH, read_only=True)
    result = conn.execute("SELECT COUNT(*) as n, COUNT(DISTINCT alpha2_code) as n_unique FROM raw.countries").fetchone()
    print(f"  Total : {result[0]} lignes, {result[1]} pays uniques")
    conn.close()

    return True


def test_2_open_meteo():
    """
    Test 2 : Open-Meteo API.

    - Fetch météo pour les 3 ports du Titanic
    - Afficher un échantillon par port
    - Charger dans DuckDB
    """
    print("\n" + "=" * 60)
    print("  TEST 2 : Open-Meteo API")
    print("=" * 60)

    from pipelines.api_ingestion.open_meteo import OpenMeteoAPI

    api = OpenMeteoAPI()

    # Fetch
    print("\n--- Fetch météo des 3 ports (7 jours) ---")
    df = api.fetch_titanic_ports_weather("2024-04-10", "2024-04-14")
    print(f"  {len(df)} lignes récupérées")
    print(f"  Colonnes : {list(df.columns)}")

    # Aperçu par port
    print("\n--- Aperçu par port ---")
    for city in df["city"].unique():
        city_df = df[df["city"] == city]
        temp_mean = city_df["temperature_2m_mean"].mean()
        precip = city_df["precipitation_sum"].sum()
        print(f"  {city:15} | {len(city_df)} jours | "
              f"Temp moy: {temp_mean:.1f}°C | Précip total: {precip:.1f}mm")

    # Charger dans DuckDB
    print("\n--- Chargement dans DuckDB ---")
    count = api.load_to_duckdb(df, table="raw.weather")
    print(f"  ✅ {count} lignes dans raw.weather")

    return True


def test_3_generic_client():
    """
    Test 3 : Client générique avec JSONPlaceholder.

    - Tester le client HTTP de base
    - Fetch des users, posts, comments
    """
    print("\n" + "=" * 60)
    print("  TEST 3 : Client générique (JSONPlaceholder)")
    print("=" * 60)

    from pipelines.api_ingestion.generic_api import GenericAPIClient

    client = GenericAPIClient(
        base_url="https://jsonplaceholder.typicode.com",
        timeout=15,
        rate_limit_delay=0.1,
    )

    # Users
    print("\n--- Fetch /users ---")
    users = client.fetch_json("/users")
    print(f"  {len(users)} utilisateurs")
    for u in users[:3]:
        print(f"  - {u['name']} ({u['email']})")

    # Posts
    print("\n--- Fetch /posts (user 1) ---")
    posts = client.fetch_json("/posts", params={"userId": 1})
    print(f"  {len(posts)} posts pour user 1")

    # Comments
    print("\n--- Fetch /comments (post 1) ---")
    comments = client.fetch_json("/comments", params={"postId": 1})
    print(f"  {len(comments)} commentaires sur le post 1")

    return True


def test_4_verify_duckdb():
    """
    Test 4 : Vérifier que les données sont bien dans DuckDB.

    Lister les tables et compter les lignes.
    """
    print("\n" + "=" * 60)
    print("  TEST 4 : Vérification DuckDB")
    print("=" * 60)

    import duckdb
    conn = duckdb.connect(DB_PATH, read_only=True)

    # Lister les tables raw.*
    print("\n--- Tables dans le schéma raw ---")
    tables = conn.execute("""
        SELECT table_schema, table_name
        FROM information_schema.tables
        WHERE table_schema = 'raw'
        ORDER BY table_name
    """).fetchall()

    for schema, table in tables:
        count = conn.execute(f'SELECT COUNT(*) FROM "{schema}"."{table}"').fetchone()[0]
        print(f"  {schema}.{table:20} : {count:>6} lignes")

    conn.close()
    return True


# ─── Menu principal ──────────────────────────────────────────
if __name__ == "__main__":
    tests = {
        "1": ("REST Countries API", test_1_rest_countries),
        "2": ("Open-Meteo API", test_2_open_meteo),
        "3": ("Client générique (JSONPlaceholder)", test_3_generic_client),
        "4": ("Vérification DuckDB", test_4_verify_duckdb),
    }

    print("=" * 60)
    print("  DATA ENGINEERING LAB - Tests API Ingestion")
    print("=" * 60)
    print()

    for key, (name, _) in tests.items():
        print(f"  {key}. {name}")
    print()

    choice = input("Choix (1-4, ou 'all') : ").strip()

    if choice == "all":
        for key, (name, func) in tests.items():
            try:
                func()
            except Exception as e:
                print(f"\n  ❌ ERREUR dans test {key} : {e}")
    elif choice in tests:
        try:
            tests[choice][1]()
        except Exception as e:
            print(f"\n  ❌ ERREUR : {e}")
    else:
        print("Choix invalide.")

    print("\n✅ Tests terminés.")
