# Data Engineering Lab

> Environnement d'apprentissage Data Engineering moderne avec orchestration, transformations SQL et agent conversationnel IA.

**État :** projet d'apprentissage. Phase 1 terminée (ingestion, dbt, Prefect, qualité, agent NL→SQL) ; phases 2 et 3 non commencées (voir [Roadmap](#roadmap)).

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Python 3.9+](https://img.shields.io/badge/python-3.9+-blue.svg)](https://www.python.org/downloads/)
[![dbt](https://img.shields.io/badge/dbt-1.10+-orange.svg)](https://www.getdbt.com/)
[![Prefect](https://img.shields.io/badge/prefect-3.x-blue.svg)](https://www.prefect.io/)
[![DuckDB](https://img.shields.io/badge/DuckDB-1.4+-green.svg)](https://duckdb.org/)

## Table des matières

- [Vue d'ensemble](#vue-densemble)
- [Architecture](#architecture)
- [Quick Start](#quick-start)
- [Installation detaillee](#installation-detaillee)
- [Usage](#usage)
- [Parcours d'apprentissage](#parcours-dapprentissage)
- [Structure du projet](#structure-du-projet)
- [Documentation](#documentation)
- [Roadmap](#roadmap)
- [Contributing](#contributing)
- [License](#license)

## Vue d'ensemble

Ce projet est un environnement complet pour apprendre et pratiquer le Data Engineering moderne. Il couvre l'ensemble de la chaine de donnees, de l'ingestion brute jusqu'a l'analytics conversationnel.

### Fonctionnalites

**Data Engineering**
- Ingestion API automatisee (REST Countries, Open-Meteo)
- Data warehouse DuckDB (leger, performant, zero config)
- Transformations SQL avec dbt (staging + analytics)
- Orchestration Prefect (scheduling, monitoring, retry)
- Data quality checks automatiques (dbt tests + Python)
- Pipeline end-to-end automatise (master pipeline)

**Agent IA (NAO + Ollama)**
- Questions en langage naturel converties en SQL
- LLM local gratuit (Ollama) : pas de cle API, donnees privees
- Rapports automatiques generes par le pipeline
- Contexte enrichi (metadata, docs business, exemples SQL)

### Cas d'usage

- Analyse de survie du Titanic (891 passagers, 12 variables)
- Enrichissement avec donnees geographiques (~250 pays via REST Countries)
- Donnees meteo des ports d'embarquement (Open-Meteo)
- Rapport automatique quotidien via NAO

## Architecture

```
                    APIs externes                         Outputs
                    ─────────────                         ───────

                ┌── REST Countries ──┐
                │                    ▼
  Schedule ────►│ Prefect        raw.countries ──► stg_countries ──┐
  (8h/jour)     │ Orchestration                                    │
                │                    ▼                             ▼
                │   Kaggle CSV ──► raw.titanic ──► stg_titanic ──► analytics_titanic_enriched
                │                                      │          ► survival_by_class
                │                    ▼                  │          ► passenger_demographics
                └── Open-Meteo ──► raw.weather ──► stg_weather    ► family_analysis
                                                       │
                                                       ▼
                                                  NAO Rapport (JSON)
                                                  Prefect Dashboard
```

### Couches de donnees (Medallion Architecture)

| Couche | Schema | Description | Tables |
|--------|--------|-------------|--------|
| Bronze | `raw` | Donnees brutes non transformees | `titanic`, `countries`, `weather` |
| Silver | `staging` | Nettoyees, typees, enrichies | `stg_titanic`, `stg_countries`, `stg_weather` |
| Gold | `analytics` | Agregations business | `survival_by_class`, `passenger_demographics`, `family_analysis`, `analytics_titanic_enriched` |

## Quick Start

```bash
# 1. Cloner le projet
git clone https://github.com/valentinproux/data-engineering-lab.git
cd data-engineering-lab

# 2. Setup automatique (~5 min)
chmod +x scripts/setup.sh
./scripts/setup.sh

# 3. Activer l'environnement
source .venv/bin/activate

# 4. Lancer le pipeline complet
make flow-master

# 5. Explorer les resultats
duckdb data/warehouse.duckdb -c "SELECT * FROM analytics.survival_by_class;"
```

## Installation detaillee

> Voir [docs/SETUP.md](docs/SETUP.md) pour le guide complet etape par etape.

### Prerequis

| Logiciel | Version | Usage |
|----------|---------|-------|
| Python | 3.9+ | Runtime principal |
| Git | 2.x+ | Versioning |
| Homebrew | (macOS) | Package manager |
| Ollama | latest | LLM local (optionnel, pour NAO NLP) |

### Installation rapide

```bash
# Creer l'environnement virtuel
python3 -m venv .venv
source .venv/bin/activate

# Installer les dependances
pip install --upgrade pip
pip install -r requirements.txt

# Initialiser DuckDB avec le dataset Titanic
python scripts/setup_duckdb.py

# Configurer et lancer dbt
cd dbt_project && dbt run && dbt test && cd ..
```

Ou avec le Makefile :

```bash
make setup    # venv + deps + DuckDB
make dbt-run  # Transformations
make dbt-test # Tests qualite
```

### Configuration NAO (optionnel)

NAO necessite Python 3.10+ et Ollama :

```bash
# Installer Ollama
brew install ollama
ollama serve &
ollama pull qwen2.5:7b

# Installer NAO dans son propre venv
bash scripts/setup_nao.sh

# Lancer
make nao-chat  # → http://localhost:5005
```

## Usage

### Commandes principales

```bash
# ── Pipeline ──────────────────────────────────
make flow-master    # Pipeline complet end-to-end (7 etapes)
make flow-report    # Rapport NAO automatique seul
make flow-api       # Ingestion APIs uniquement
make flow-full      # Pipeline sans NAO

# ── dbt ───────────────────────────────────────
make dbt-run        # Executer les modeles
make dbt-test       # Lancer les tests
make dbt-docs       # Documentation (http://localhost:8080)

# ── NAO (agent IA) ───────────────────────────
make nao-debug      # Verifier la config (DuckDB + LLM)
make nao-sync       # Synchroniser le contexte
make nao-chat       # Interface web (http://localhost:5005)

# ── Monitoring ────────────────────────────────
make prefect-server # Dashboard Prefect (http://localhost:4200)
make test-pipeline  # Tester tous les composants
make test           # Tests pytest

# ── Utilitaires ──────────────────────────────
make help           # Toutes les commandes
make clean          # Nettoyer les fichiers generes
make sql            # DuckDB en ligne de commande
make notebook       # Jupyter Lab
```

### Master Pipeline (flow-master)

Le pipeline end-to-end en 7 etapes :

| Etape | Description | Retry |
|-------|-------------|-------|
| 1 | Ingestion APIs (REST Countries + Open-Meteo) | 2x |
| 2 | dbt run (staging + analytics) | - |
| 3 | dbt test (quality SQL) | - |
| 4 | Checks qualite custom (Python) | - |
| 5 | Mise a jour status NAO | 2x |
| 6 | Rapport NAO automatique | - |
| 7 | Notification + metriques | - |

```bash
# Pipeline complet
make flow-master

# Sans ingestion API (utilise les donnees existantes)
python flows/master_pipeline_flow.py --skip-api

# Sans rapport NAO
python flows/master_pipeline_flow.py --skip-report
```

### Scheduling (planification quotidienne)

```bash
# Enregistrer le deployment (cron 8h Europe/Paris)
python scripts/schedule_pipeline.py

# Demarrer l'agent Prefect (execute les flows planifies)
.venv/bin/prefect agent start -q default
```

### Resultats

| Quoi | Ou |
|------|----|
| Donnees | `data/warehouse.duckdb` (DuckDB) |
| Rapport JSON | `data/exports/nao_report_*.json` |
| Logs requetes | `nao/logs/query_logs.jsonl` |
| Metriques pipeline | `nao/logs/pipeline_metrics.jsonl` |
| Dashboard Prefect | http://localhost:4200 |

## Parcours d'apprentissage

Le projet est structure en 10 niveaux progressifs :

| Niveau | Theme | Commande |
|--------|-------|----------|
| 1 | SQL fondamental (SELECT, WHERE, GROUP BY, JOIN) | `duckdb data/warehouse.duckdb` puis `.read sql/01_basics/*.sql` |
| 2 | SQL intermediaire (Window functions, CTEs) | `.read sql/02_intermediate/*.sql` |
| 3 | SQL avance (PIVOT, analytics) | `.read sql/03_advanced/*.sql` |
| 4 | Python + DuckDB | `python scripts/01_explore_data.py` |
| 5 | dbt (transformations SQL) | `make dbt-run && make dbt-test` |
| 6 | Prefect (orchestration) | `make flow-etl` |
| 7 | Ingestion APIs | `make flow-api` |
| 8 | NAO (agent IA) | `make nao-chat` |
| 9 | Tests qualite | `make test` |
| 10 | Notebooks Jupyter | `make notebook` |

## Structure du projet

```
data-engineering-lab/
├── data/                          # Data warehouse
│   ├── warehouse.duckdb           # Base DuckDB (raw, staging, analytics)
│   ├── raw/                       # Fichiers CSV sources
│   └── exports/                   # Rapports et exports
│
├── sql/                           # Exercices SQL progressifs (9 fichiers)
│   ├── 01_basics/                 # SELECT, WHERE, GROUP BY, JOIN
│   ├── 02_intermediate/           # Window functions, CTEs, subqueries
│   └── 03_advanced/               # PIVOT, analytics avancees
│
├── scripts/                       # Scripts utilitaires
│   ├── setup.sh                   # Setup automatique
│   ├── setup_duckdb.py            # Initialisation DuckDB
│   ├── setup_nao.sh               # Setup NAO
│   ├── schedule_pipeline.py       # Planification Prefect
│   └── test_full_pipeline.sh      # Tests end-to-end
│
├── dbt_project/                   # Transformations SQL (dbt)
│   ├── models/
│   │   ├── staging/               # 3 modeles (titanic, countries, weather)
│   │   └── analytics/             # 4 modeles (survie, demo, familles, enrichi)
│   ├── profiles.yml               # Connexion DuckDB (chemin relatif)
│   └── dbt_project.yml
│
├── flows/                         # Flows Prefect (orchestration)
│   ├── master_pipeline_flow.py    # Pipeline end-to-end (7 etapes)
│   ├── nao_integration_flow.py    # Rapport NAO automatique
│   ├── api_ingestion_flow.py      # Ingestion APIs → DuckDB → dbt
│   ├── full_pipeline_flow.py      # Pipeline complet (sans NAO)
│   ├── dbt_flow.py                # dbt debug → run → test
│   └── etl_flow.py                # ETL simple
│
├── pipelines/                     # Clients API et ETL
│   ├── api_ingestion/             # REST Countries, Open-Meteo
│   └── config/                    # Configuration YAML
│
├── tasks/                         # Tasks Prefect reutilisables
│   ├── data_ingestion.py          # Download CSV, load to DuckDB
│   ├── dbt_runner.py              # Wrapper dbt
│   ├── quality_checks.py          # Checks qualite
│   ├── nao_tasks.py               # Generation rapports
│   └── notification_tasks.py      # Alertes et metriques
│
├── nao/                           # Agent IA conversationnel
│   ├── nao_config.yaml            # Config DuckDB + LLM
│   ├── RULES.md                   # Regles de l'agent
│   ├── client/                    # Client Python (NAOClient)
│   ├── automated_reports/         # Templates YAML
│   ├── docs/                      # Documentation business
│   ├── queries/                   # Exemples SQL
│   └── logs/                      # Logs et metriques
│
├── tests/                         # Tests pytest
├── notebooks/                     # Jupyter Notebooks (3)
├── examples/                      # Exemples interactifs
├── docs/                          # Documentation
│
├── Makefile                       # ~30 commandes raccourcies
├── requirements.txt               # Dependances Python
├── LICENSE                        # MIT
└── .gitignore
```

## Documentation

| Guide | Description |
|-------|-------------|
| [SETUP.md](docs/SETUP.md) | Installation step-by-step |
| [architecture.md](docs/architecture.md) | Architecture du projet |
| [workflow_architecture.md](docs/workflow_architecture.md) | Architecture du pipeline |
| [prefect_guide.md](docs/prefect_guide.md) | Guide Prefect complet |
| [api_integration_guide.md](docs/api_integration_guide.md) | Integration APIs |
| [nao_integration_guide.md](docs/nao_integration_guide.md) | Guide NAO + Ollama |
| [TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md) | Resolution de problemes |

## Roadmap

### Phase 1 : Fondations (fait)

- [x] DuckDB + dataset Titanic
- [x] Exercices SQL progressifs (9 fichiers)
- [x] Scripts Python (explore, transform, analytics)
- [x] Notebooks Jupyter
- [x] dbt (staging + analytics, 7 modeles, tests)
- [x] Prefect (6 flows, tasks reutilisables)
- [x] Ingestion APIs (REST Countries, Open-Meteo)
- [x] NAO agent conversationnel (Ollama local)
- [x] Master pipeline end-to-end
- [x] Scheduling (cron 8h/jour)
- [x] Tests (pytest + dbt tests + script e2e)
- [x] Documentation complete

### Phase 2 : Enrichissement (a venir)

- [ ] Dashboard Streamlit
- [ ] Sources supplementaires (PostgreSQL, CoinGecko)
- [ ] ML models sur donnees transformees
- [ ] Alerting avance (Slack webhook, email SMTP)

### Phase 3 : Production (a venir)

- [ ] Docker containerization
- [ ] CI/CD GitHub Actions
- [ ] Monitoring (Prometheus/Grafana)
- [ ] Data catalog (DataHub)

## Contributing

Voir [CONTRIBUTING.md](CONTRIBUTING.md) pour les guidelines.

## License

[MIT License](LICENSE) - Valentin PROUX, 2026

## Remerciements

- [DuckDB](https://duckdb.org/) - Base de donnees analytique
- [dbt](https://www.getdbt.com/) - Transformations SQL
- [Prefect](https://www.prefect.io/) - Orchestration
- [NAO](https://getnao.io/) - Agent analytics
- [Ollama](https://ollama.ai/) - LLM local
- [Kaggle](https://www.kaggle.com/) - Dataset Titanic

---

**Contact** : Valentin PROUX - [@valentinproux](https://github.com/valentinproux)
