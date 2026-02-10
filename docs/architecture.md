# Architecture du Data Engineering Lab

## Vue d'ensemble

Ce projet implémente un pipeline de données moderne en local, suivant les bonnes pratiques du Data Engineering.

```
┌─────────────┐     ┌─────────────┐     ┌──────────────┐     ┌────────────┐
│   Sources   │ ──> │   Raw       │ ──> │   Staging    │ ──> │  Analytics │
│   (CSV)     │     │   (brut)    │     │  (nettoyé)   │     │  (métier)  │
└─────────────┘     └─────────────┘     └──────────────┘     └────────────┘
      │                    │                    │                    │
  setup_duckdb.py    raw.titanic      staging.stg_titanic    analytics.*
                     raw.classes
                     raw.ports
```

## Orchestration Prefect

L'orchestration est gérée par **Prefect** avec une architecture modulaire :

```
pipelines/
├── __init__.py                  # Documentation du package
├── config.py                    # Configuration partagée (chemins, connexion DB)
│
├── tasks/                       # Tâches réutilisables (@task)
│   ├── __init__.py              # Exports centralisés
│   ├── extract.py               # check_source_data()
│   ├── transform.py             # build_staging(), build_analytics()
│   ├── quality.py               # check_completeness(), check_validity(), ...
│   └── dbt.py                   # run_dbt_command()
│
├── etl_pipeline.py              # Flow ETL (raw → staging → analytics)
├── dbt_pipeline.py              # Flow dbt (run + test)
├── data_quality_checks.py       # Flow qualité (tous les checks)
└── master_pipeline.py           # Flow maître (orchestre tout)
```

### Flows disponibles

| Flow | Commande | Description |
|------|----------|-------------|
| **ETL Pipeline** | `make prefect-etl` | raw → staging → analytics via Python |
| **dbt Pipeline** | `make prefect-dbt` | Exécute dbt run + dbt test |
| **Quality Pipeline** | `make prefect-quality` | Tous les checks de qualité |
| **Master (python)** | `make prefect-master` | Pipeline complet mode Python |
| **Master (dbt)** | `make prefect-master-dbt` | Pipeline complet mode dbt |
| **Master (full)** | `make prefect-master-full` | Python staging + dbt analytics |

### DAG du Master Pipeline

```
                    ┌──────────────────┐
                    │ check_source_data│
                    └────────┬─────────┘
                             │
              ┌──────────────┴──────────────┐
              │                             │
    ┌─────────▼─────────┐     ┌─────────────▼──────────┐
    │ check_completeness│     │  check_uniqueness      │
    └─────────┬─────────┘     └─────────────┬──────────┘
              │                             │
              └──────────────┬──────────────┘
                             │
              ┌──────────────▼──────────────┐
              │       check_validity        │
              └──────────────┬──────────────┘
                             │
              ┌──────────────▼──────────────┐
              │    build_staging (Python)    │
              │    ── OU ──                 │
              │    dbt run (SQL)            │
              └──────────────┬──────────────┘
                             │
              ┌──────────────▼──────────────┐
              │   check_staging_quality     │
              └──────────────┬──────────────┘
                             │
              ┌──────────────▼──────────────┐
              │    build_analytics (Python)  │
              │    ── OU ──                 │
              │    dbt test (SQL)           │
              └──────────────┬──────────────┘
                             │
              ┌──────────────▼──────────────┐
              │     check_row_counts        │
              └──────────────┬──────────────┘
                             │
                    ┌────────▼─────────┐
                    │  Rapport final   │
                    └──────────────────┘
```

### 3 modes d'exécution

| Mode | Staging | Analytics | Tests |
|------|---------|-----------|-------|
| `python` | Python `build_staging()` | Python `build_analytics()` | Quality checks |
| `dbt` | dbt `stg_titanic` | dbt analytics models | dbt test + quality checks |
| `full` | Python staging | Python analytics + dbt run + dbt test | Tous |

### Prefect UI

Pour visualiser les exécutions dans l'interface Prefect :

```bash
make prefect-server    # Lance http://localhost:4200
# Dans un autre terminal :
make prefect-master    # Exécuter un pipeline
```

## Flux de données

### 1. Ingestion (Extract)
- **Script** : `scripts/setup_duckdb.py`
- **Source** : CSV Titanic depuis GitHub
- **Destination** : `raw.titanic` dans DuckDB
- **Fréquence** : One-shot (initialisation)

### 2. Transformation (Transform)
- **Outil principal** : dbt (`dbt_project/`) ou Python (`pipelines/tasks/transform.py`)
- **Source** : `raw.titanic`
- **Destination** : `staging.stg_titanic`
- **Transformations** :
  - Renommage des colonnes en snake_case
  - Extraction du titre du nom (Mr, Mrs, Miss, etc.)
  - Imputation de l'âge par médiane du titre
  - Standardisation du genre (M/F)
  - Calcul de la taille de la famille
  - Identification du pont de la cabine

### 3. Analyse (Load/Serve)
- **Outil** : dbt ou Python
- **Source** : `staging.stg_titanic`
- **Destinations** :
  - `analytics.survival_by_class` : Taux de survie par classe
  - `analytics.passenger_demographics` : Démographie par segment
  - `analytics.family_analysis` : Impact de la famille
  - `analytics.survival_by_title` : Analyse par titre

## Outils et leur rôle

### DuckDB (Data Warehouse)
Base de données analytique embarquée. Remplace PostgreSQL/BigQuery/Snowflake pour l'apprentissage.
- Supporte le SQL analytique complet
- Format fichier unique (`.duckdb`)
- Performances excellentes sur du analytique

### dbt (Transformations)
Framework de transformation SQL qui gère :
- La dépendance entre modèles (DAG)
- Les tests de données
- La documentation auto-générée
- La matérialisation (view, table, incremental)

### Prefect (Orchestration)
Orchestrateur de workflows Python :
- **Tasks** : unités de travail réutilisables (extraction, transformation, qualité)
- **Flows** : pipelines composés de tasks avec gestion des dépendances
- **Retries** : relance automatique en cas d'erreur
- **Observabilité** : logs structurés, métriques, UI web
- **Architecture modulaire** : tasks dans `pipelines/tasks/`, flows dans `pipelines/`

### pytest (Tests)
Framework de tests pour la qualité des données :
- Tests de complétude
- Tests d'unicité
- Tests de validité des valeurs
- Tests statistiques (sanity checks)

## Patterns de Data Engineering

### 1. ELT (Extract-Load-Transform)
Les données sont d'abord chargées brutes, puis transformées en place.

### 2. Medallion Architecture (Bronze/Silver/Gold)
```
raw (Bronze)     → Données telles quelles
staging (Silver) → Données nettoyées et standardisées
analytics (Gold) → Données agrégées prêtes pour l'analyse
```

### 3. Idempotence
Chaque étape peut être rejouée sans effet de bord (CREATE OR REPLACE).

### 4. Tests à chaque couche
- Tests sur les sources (raw) — pré-transformation
- Tests sur les transformations (staging) — post-transformation
- Tests sur les résultats (analytics) — post-agrégation

### 5. Séparation Tasks / Flows
- Les **tasks** sont unitaires et réutilisables
- Les **flows** composent les tasks en pipelines cohérents
- Le **master flow** orchestre les flows entre eux

### 6. Documentation as Code
La documentation est générée depuis le code (dbt docs, docstrings Python).
