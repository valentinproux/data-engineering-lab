# Données d'enrichissement (Pays & Météo)

## staging.stg_countries

Données pays depuis REST Countries API. ~250 pays avec :

| Colonne | Type | Description |
|---------|------|-------------|
| `country_code_2` | string | Code ISO alpha-2 (FR, GB, IE) — clé primaire |
| `country_code_3` | string | Code ISO alpha-3 (FRA, GBR, IRL) |
| `country_name` | string | Nom du pays en anglais |
| `capital_city` | string | Capitale |
| `region` | string | Région (Europe, Asia, etc.) |
| `subregion` | string | Sous-région (Western Europe, etc.) |
| `population` | integer | Population |
| `area_km2` | float | Superficie en km² |
| `population_density_km2` | float | Habitants / km² |
| `currency_code` | string | Code monnaie (EUR, GBP) |
| `languages` | string | Langues parlées |
| `titanic_embarkation_code` | string | S (GB), C (FR), Q (IE), NULL sinon |

### Jointure Titanic ↔ Countries

```sql
-- Via embarkation_port → titanic_embarkation_code
SELECT t.*, c.country_name, c.population
FROM staging.stg_titanic t
JOIN staging.stg_countries c
    ON t.embarkation_port = c.titanic_embarkation_code;
```

Ou mieux : utiliser directement `analytics.analytics_titanic_enriched`.

## staging.stg_weather

Données météo des 3 ports du Titanic (Open-Meteo API) :

| Colonne | Type | Description |
|---------|------|-------------|
| `port_city` | string | Southampton, Cherbourg, Queenstown |
| `embarkation_code` | string | S, C, Q |
| `weather_date` | date | Date de la mesure |
| `temp_max_celsius` | float | Temp. max du jour (°C) |
| `temp_min_celsius` | float | Temp. min du jour (°C) |
| `temp_mean_celsius` | float | Temp. moyenne du jour (°C) |
| `precipitation_mm` | float | Précipitations (mm) |
| `wind_max_kmh` | float | Vent max (km/h) |
| `weather_description` | string | Clear sky, Rain, Snow, etc. |

## analytics.analytics_titanic_enriched

Table dénormalisée : chaque passager + infos pays d'embarquement.

Colonnes ajoutées (par rapport à stg_titanic) :
- `embarkation_city` : Southampton, Cherbourg, Queenstown
- `embarkation_country` : United Kingdom, France, Ireland
- `country_capital` : London, Paris, Dublin
- `country_region` : Europe
- `country_population` : population du pays
- `country_currency_code` : GBP, EUR
