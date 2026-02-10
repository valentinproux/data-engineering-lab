.PHONY: help setup install init-db etl test quality dbt-run dbt-test dbt-docs notebook explore clean flow-etl flow-dbt flow-full flow-api flow-api-test flow-example flow-master flow-report flow-schedule test-pipeline prefect-server prefect-deploy nao-debug nao-sync nao-chat all

# Variables
VENV = $(CURDIR)/.venv/bin
PYTHON = $(VENV)/python
PIP = $(VENV)/pip
DBT = $(VENV)/dbt
PYTEST = $(VENV)/pytest
JUPYTER = $(VENV)/jupyter
PREFECT = $(VENV)/prefect

# Prefect : base interne dans le projet, connecté au serveur local
export PREFECT_HOME = $(CURDIR)/.prefect
export PREFECT_API_URL = http://127.0.0.1:4200/api
export PREFECT_API_DATABASE_CONNECTION_TIMEOUT = 30
export PREFECT_SERVER_ANALYTICS_ENABLED = false

help: ## Afficher l'aide
	@echo "╔══════════════════════════════════════════════════╗"
	@echo "║       DATA ENGINEERING LAB - Commandes          ║"
	@echo "╚══════════════════════════════════════════════════╝"
	@echo ""
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'
	@echo ""

# ── INSTALLATION ─────────────────────────────────────────────

setup: venv install init-db ## Installation complète (venv + deps + DuckDB)
	@echo "✅ Installation terminée !"
	@echo "💡 Active l'environnement : source .venv/bin/activate"

venv: ## Créer l'environnement virtuel
	@test -d .venv || python3 -m venv .venv
	@echo "✅ Environnement virtuel créé"

install: venv ## Installer les dépendances
	$(PIP) install --upgrade pip
	$(PIP) install duckdb pandas polars dbt-core dbt-duckdb prefect pytest jupyter ipykernel requests pyyaml
	@echo "✅ Dépendances installées"

init-db: ## Initialiser DuckDB avec le dataset Titanic
	$(PYTHON) scripts/setup_duckdb.py
	@echo "✅ DuckDB initialisé"

# ── PIPELINES PYTHON ─────────────────────────────────────────

etl: ## Exécuter le pipeline ETL (Python simple)
	$(PYTHON) scripts/02_transform_data.py

explore: ## Explorer les données
	$(PYTHON) scripts/01_explore_data.py

analytics: ## Lancer les analyses et exports
	$(PYTHON) scripts/03_analytics_queries.py

# ── PREFECT FLOWS ────────────────────────────────────────────

flow-etl: ## Flow ETL simple (read → transform → save)
	cd $(CURDIR) && $(PYTHON) flows/etl_flow.py

flow-dbt: ## Flow dbt (debug → run → test)
	cd $(CURDIR) && $(PYTHON) flows/dbt_flow.py

flow-full: ## Pipeline complet (ingestion → dbt → qualité → notif)
	cd $(CURDIR) && $(PYTHON) flows/full_pipeline_flow.py

flow-api: ## Ingestion APIs (REST Countries + Open-Meteo → dbt)
	cd $(CURDIR) && $(PYTHON) flows/api_ingestion_flow.py

flow-api-test: ## Tester les APIs interactivement
	cd $(CURDIR) && $(PYTHON) examples/test_api_ingestion.py

flow-master: ## Master pipeline (ingestion → dbt → qualité → rapport)
	cd $(CURDIR) && $(PYTHON) flows/master_pipeline_flow.py

flow-report: ## Rapport NAO automatique (sans ingestion)
	cd $(CURDIR) && $(PYTHON) flows/nao_integration_flow.py

flow-schedule: ## Planifier le pipeline à 8h/jour (worker Prefect)
	cd $(CURDIR) && $(PYTHON) scripts/schedule_pipeline.py

flow-example: ## Menu d'exemples interactif
	cd $(CURDIR) && $(PYTHON) examples/run_flow_example.py

test-pipeline: ## Tester tous les composants du pipeline
	chmod +x scripts/test_full_pipeline.sh
	./scripts/test_full_pipeline.sh

prefect-server: ## Lancer le serveur Prefect UI (http://localhost:4200)
	$(PREFECT) server start

prefect-deploy: ## Déployer tous les flows
	$(PREFECT) deploy --all

# ── QUALITÉ / TESTS ──────────────────────────────────────────

test: ## Lancer tous les tests pytest
	$(PYTEST) tests/ -v

test-quality: ## Tests de qualité des données uniquement
	$(PYTEST) tests/test_data_quality.py -v

test-transform: ## Tests des transformations uniquement
	$(PYTEST) tests/test_transformations.py -v

# ── DBT ──────────────────────────────────────────────────────

dbt-run: ## Exécuter les modèles dbt
	cd dbt_project && $(DBT) run

dbt-test: ## Lancer les tests dbt
	cd dbt_project && $(DBT) test

dbt-build: ## dbt build (run + test)
	cd dbt_project && $(DBT) build

dbt-docs: ## Générer et servir la doc dbt
	cd dbt_project && $(DBT) docs generate && $(DBT) docs serve

dbt-debug: ## Vérifier la configuration dbt
	cd dbt_project && $(DBT) debug

dbt-full: dbt-run dbt-test ## dbt run + test séparés

# ── NOTEBOOKS ────────────────────────────────────────────────

notebook: ## Lancer Jupyter Lab
	$(JUPYTER) lab notebooks/

# ── SQL ──────────────────────────────────────────────────────

sql: ## Ouvrir DuckDB en ligne de commande
	duckdb data/warehouse.duckdb

# ── NAO (Agent Analytics) ────────────────────────────────────
NAO = $(CURDIR)/nao/.venv/bin/nao

nao-debug: ## Vérifier la configuration NAO (DB + LLM)
	cd nao && $(NAO) debug

nao-sync: ## Synchroniser le contexte NAO (schémas DuckDB)
	cd nao && $(NAO) sync

nao-chat: ## Lancer l'agent NAO (chat UI → http://localhost:5005)
	cd nao && $(NAO) chat

# ── NETTOYAGE ────────────────────────────────────────────────

clean: ## Nettoyer les fichiers générés
	rm -rf data/exports/*.csv data/exports/*.json
	rm -rf dbt_project/target dbt_project/dbt_packages dbt_project/logs
	rm -rf .pytest_cache tests/__pycache__ **/__pycache__
	rm -rf .prefect
	@echo "✅ Fichiers nettoyés"

# ── PIPELINES COMPLETS ───────────────────────────────────────

all: flow-master ## Master pipeline end-to-end
	@echo "✅ Master pipeline exécuté avec succès !"
