# Guide d'intégration API - Data Engineering Lab

## APIs intégrées

| API | URL | Données | Auth | Rate limit |
|-----|-----|---------|------|------------|
| **REST Countries** | https://restcountries.com/v3.1 | Pays (~250) | Aucune | ~50 req/min |
| **Open-Meteo** | https://api.open-meteo.com/v1 | Météo historique & prévisions | Aucune | ~600 req/min |
| **JSONPlaceholder** | https://jsonplaceholder.typicode.com | Fake data (users, posts) | Aucune | Illimité |

---

## Architecture

```
pipelines/
├── api_ingestion/
│   ├── __init__.py
│   ├── generic_api.py           ← Client HTTP de base (retry, rate limit)
│   ├── rest_countries.py        ← Client REST Countries
│   └── open_meteo.py            ← Client Open-Meteo
├── config/
│   └── api_config.yaml          ← Configuration centralisée
│
flows/
└── api_ingestion_flow.py        ← Flow Prefect orchestrant le tout
│
dbt_project/models/
├── staging/
│   ├── stg_countries.sql        ← Nettoyage données pays
│   └── stg_weather.sql          ← Nettoyage données météo
└── analytics/
    └── analytics_titanic_enriched.sql  ← JOIN Titanic + Countries
```

### Flux de données

```
API REST Countries ──→ raw.countries ──→ stg_countries ──┐
                                                          ├──→ analytics_titanic_enriched
raw.titanic ──→ stg_titanic ─────────────────────────────┘

API Open-Meteo ──→ raw.weather ──→ stg_weather
```

---

## REST Countries API

### Endpoint principal

```
GET https://restcountries.com/v3.1/all
```

### Structure de la réponse

```json
[
  {
    "name": {
      "common": "France",
      "official": "French Republic"
    },
    "cca2": "FR",
    "cca3": "FRA",
    "capital": ["Paris"],
    "population": 67390000,
    "region": "Europe",
    "subregion": "Western Europe",
    "area": 551695.0,
    "currencies": {
      "EUR": {"name": "Euro", "symbol": "€"}
    },
    "languages": {
      "fra": "French"
    },
    "latlng": [46.0, 2.0]
  }
]
```

### Colonnes extraites dans DuckDB

| Colonne | Type | Description |
|---------|------|-------------|
| country_name | VARCHAR | Nom courant |
| official_name | VARCHAR | Nom officiel |
| alpha2_code | VARCHAR | Code ISO 2 lettres (FR) |
| alpha3_code | VARCHAR | Code ISO 3 lettres (FRA) |
| capital | VARCHAR | Capitale |
| region | VARCHAR | Région du monde |
| subregion | VARCHAR | Sous-région |
| population | BIGINT | Population |
| area_km2 | DOUBLE | Superficie en km² |
| latitude | DOUBLE | Latitude |
| longitude | DOUBLE | Longitude |
| currency_code | VARCHAR | Code monnaie (EUR) |
| currency_name | VARCHAR | Nom monnaie (Euro) |
| languages | VARCHAR | Langues (séparées par virgule) |

### Utilisation

```python
from pipelines.api_ingestion.rest_countries import RestCountriesAPI

api = RestCountriesAPI()

# Tous les pays
df = api.fetch_all_countries()

# Un pays spécifique
df_fr = api.fetch_country_by_code("FR")

# Charger dans DuckDB
api.load_to_duckdb(df)
```

---

## Open-Meteo API

### Endpoint principal

```
GET https://api.open-meteo.com/v1/forecast?latitude=48.85&longitude=2.35&daily=temperature_2m_max,temperature_2m_min&start_date=2024-04-01&end_date=2024-04-07
```

### Structure de la réponse

```json
{
  "latitude": 48.86,
  "longitude": 2.34,
  "elevation": 34.0,
  "daily": {
    "time": ["2024-04-01", "2024-04-02"],
    "temperature_2m_max": [15.2, 16.8],
    "temperature_2m_min": [7.3, 8.1],
    "temperature_2m_mean": [11.2, 12.4],
    "precipitation_sum": [0.0, 2.3],
    "rain_sum": [0.0, 2.3],
    "windspeed_10m_max": [15.4, 22.1],
    "windgusts_10m_max": [28.0, 45.0],
    "weathercode": [0, 61]
  }
}
```

### Ports du Titanic pré-configurés

| Port | Code | Latitude | Longitude | Pays |
|------|------|----------|-----------|------|
| Southampton | S | 50.9097 | -1.4044 | United Kingdom |
| Cherbourg | C | 49.6337 | -1.6222 | France |
| Queenstown | Q | 51.8503 | -8.2943 | Ireland |

### Utilisation

```python
from pipelines.api_ingestion.open_meteo import OpenMeteoAPI

api = OpenMeteoAPI()

# Météo d'une ville
df = api.fetch_weather_for_city("Paris", 48.85, 2.35, "2024-04-01", "2024-04-07")

# Météo des 3 ports du Titanic
df = api.fetch_titanic_ports_weather("2024-04-01", "2024-04-14")

# Charger dans DuckDB
api.load_to_duckdb(df)
```

### Codes météo (weathercode)

| Code | Description |
|------|-------------|
| 0 | Ciel clair |
| 1, 2, 3 | Partiellement nuageux |
| 45, 48 | Brouillard |
| 51, 53, 55 | Bruine |
| 61, 63, 65 | Pluie |
| 71, 73, 75 | Neige |
| 80, 81, 82 | Averses |
| 95, 96, 99 | Orage |

---

## JSONPlaceholder (test / demo)

API de test avec des données fictives. Pas de client dédié, utilise `GenericAPIClient`.

```python
from pipelines.api_ingestion.generic_api import GenericAPIClient

client = GenericAPIClient(base_url="https://jsonplaceholder.typicode.com")

users = client.fetch_json("/users")        # 10 users
posts = client.fetch_json("/posts")        # 100 posts
comments = client.fetch_json("/comments")  # 500 comments
```

---

## Comment ajouter une nouvelle API

### 1. Créer le client

Créer un fichier `pipelines/api_ingestion/mon_api.py` :

```python
from pipelines.api_ingestion.generic_api import GenericAPIClient

class MonAPI:
    def __init__(self):
        self.client = GenericAPIClient(
            base_url="https://api.exemple.com",
            timeout=30,
            rate_limit_delay=0.5,
        )

    def fetch_data(self):
        data = self.client.fetch_json("/endpoint")
        return self._transform(data)

    def _transform(self, data):
        # Convertir en DataFrame
        import pandas as pd
        return pd.DataFrame(data)

    def load_to_duckdb(self, df, table="raw.mon_dataset"):
        import duckdb
        conn = duckdb.connect("data/warehouse.duckdb")
        conn.register("df_temp", df)
        conn.execute(f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM df_temp")
        conn.close()
```

### 2. Ajouter la config

Ajouter dans `pipelines/config/api_config.yaml` :

```yaml
mon_api:
  base_url: "https://api.exemple.com"
  endpoints:
    data: "/endpoint"
  rate_limit:
    delay_between_requests: 0.5
  timeout: 30
  target_table: "raw.mon_dataset"
```

### 3. Créer le modèle dbt

`dbt_project/models/staging/stg_mon_dataset.sql` :

```sql
with source as (
    select * from {{ source('raw', 'mon_dataset') }}
)
select
    -- colonnes nettoyées
    *
from source
```

### 4. Ajouter au flow

Dans `flows/api_ingestion_flow.py`, ajouter une task.

### 5. Ajouter la source dbt

Dans `dbt_project/models/staging/_staging__sources.yml` :

```yaml
- name: mon_dataset
  description: "Description"
```

---

## Commandes

```bash
# Flow complet (countries + weather + dbt)
make flow-api

# Test interactif des APIs
make flow-api-test

# Seulement les pays
python flows/api_ingestion_flow.py --countries-only

# Seulement la météo
python flows/api_ingestion_flow.py --weather-only

# Sans dbt refresh
python flows/api_ingestion_flow.py --no-dbt
```

---

## Troubleshooting

### "Connection refused" / "Timeout"

L'API est peut-être indisponible. Le retry automatique (3 tentatives) gère les erreurs temporaires.

```python
# Augmenter le timeout si nécessaire
client = GenericAPIClient(base_url="...", timeout=60)
```

### "Rate limited" (HTTP 429)

Le client `GenericAPIClient` gère automatiquement les 429 avec retry. Si ça persiste, augmentez le `rate_limit_delay` dans la config.

### "DuckDB locked"

Fermer DBeaver avant de lancer l'ingestion. DuckDB n'accepte qu'un seul écrivain.

### "Empty DataFrame"

L'API a renvoyé des données vides. Vérifiez :
1. Les paramètres de la requête (dates, coordonnées)
2. L'URL de l'endpoint
3. La connexion internet

### Données incohérentes après ingestion

```sql
-- Vérifier les données chargées
SELECT COUNT(*), COUNT(DISTINCT alpha2_code) FROM raw.countries;
SELECT COUNT(*), COUNT(DISTINCT city) FROM raw.weather;
```
