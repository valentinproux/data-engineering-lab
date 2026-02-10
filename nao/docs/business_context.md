# Contexte Business

## Objectif du projet

Environnement d'apprentissage Data Engineering construit autour du dataset Titanic.

## Architecture du Data Warehouse

Le data warehouse DuckDB suit une architecture Medallion en 3 couches :

### Schéma `raw` — Données brutes
- **raw.titanic** : Dataset Kaggle original (891 passagers, colonnes en PascalCase)
- **raw.countries** : REST Countries API (~250 pays)
- **raw.weather** : Open-Meteo API (météo des 3 ports)

### Schéma `staging` — Données nettoyées (transformées par dbt)
- **staging.stg_titanic** : Titanic nettoyé (âge imputé, genre M/F, famille calculée)
- **staging.stg_countries** : Pays nettoyés (densité calculée, mapping ports Titanic)
- **staging.stg_weather** : Météo nettoyée (moyennes, descriptions en texte)

### Schéma `analytics` — Tables agrégées
- **analytics.survival_by_class** : Taux de survie par classe (3 lignes)
- **analytics.passenger_demographics** : Démographie par tranche d'âge
- **analytics.family_analysis** : Impact de la famille sur la survie
- **analytics.analytics_titanic_enriched** : Titanic + données pays (dénormalisé, 891 lignes)

## Définitions métier

| Terme | Définition | SQL |
|-------|------------|-----|
| Taux de survie | % de survivants | `100.0 * SUM(CASE WHEN survived THEN 1 ELSE 0 END) / COUNT(*)` |
| Voyageur seul | Sans famille à bord | `family_size = 0` |
| Famille | Frères/sœurs/conjoints + parents/enfants | `siblings_spouses + parents_children` |
| Enfant | Moins de 12 ans | `age < 12` |
| Adolescent | 12-17 ans | `age >= 12 AND age < 18` |

## Sources de données

| Source | Type | Table raw |
|--------|------|-----------|
| Titanic | CSV Kaggle | raw.titanic |
| Pays | REST Countries API | raw.countries |
| Météo | Open-Meteo API | raw.weather |
