import duckdb
import pandas as pd
import os

# Créer le dossier data
os.makedirs('data', exist_ok=True)

print("🦆 Configuration de DuckDB...\n")

# Connexion à DuckDB (crée le fichier automatiquement)
db_path = 'data/warehouse.duckdb'
conn = duckdb.connect(db_path)

print(f"✅ Connexion à {db_path}\n")

# Créer les schémas
print("📁 Création des schémas...")
conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
conn.execute("CREATE SCHEMA IF NOT EXISTS staging")
conn.execute("CREATE SCHEMA IF NOT EXISTS analytics")
print("✅ Schémas créés : raw, staging, analytics\n")

# Télécharger et charger le dataset Titanic
print("📥 Téléchargement du dataset Titanic...")
url = 'https://raw.githubusercontent.com/datasciencedojo/datasets/master/titanic.csv'
df = pd.read_csv(url)
print(f"✅ Dataset téléchargé : {len(df)} lignes, {len(df.columns)} colonnes\n")

# Créer la table dans le schéma raw
print("💾 Création de la table raw.titanic...")
conn.execute("DROP TABLE IF EXISTS raw.titanic")
conn.register('df_temp', df)
conn.execute("CREATE TABLE raw.titanic AS SELECT * FROM df_temp")
print("✅ Table raw.titanic créée\n")

# Vérifier
count = conn.execute("SELECT COUNT(*) as total FROM raw.titanic").fetchone()[0]
print(f"🔍 Vérification : {count} lignes dans raw.titanic\n")

# Afficher un aperçu
print("📊 Aperçu des données :")
preview = conn.execute("SELECT * FROM raw.titanic LIMIT 5").fetchdf()
print(preview)
print()

# Statistiques
print("📈 Statistiques rapides :")
stats = conn.execute("""
    SELECT 
        COUNT(*) as total_passengers,
        SUM(CASE WHEN Survived = 1 THEN 1 ELSE 0 END) as survivors,
        ROUND(AVG(Age), 2) as avg_age
    FROM raw.titanic
""").fetchdf()
print(stats)
print()

# Fermer la connexion
conn.close()

print("🎉 DuckDB configuré avec succès !")
print(f"📍 Base de données : {os.path.abspath(db_path)}")