# Architecture du Workflow

## Vue d'ensemble

Le Master Pipeline orchestre le workflow complet de données, de l'ingestion jusqu'au rapport analytics automatique.

```mermaid
graph TD
    A[🕗 Schedule 8h/jour] --> B[Master Pipeline]
    
    B --> C[📦 Ingestion APIs]
    C --> C1[REST Countries → raw.countries]
    C --> C2[Open-Meteo → raw.weather]
    
    C1 --> D[🏗️ dbt run]
    C2 --> D
    D --> D1[staging.stg_titanic]
    D --> D2[staging.stg_countries]
    D --> D3[staging.stg_weather]
    D --> D4[analytics.*]
    
    D --> E[🧪 dbt test]
    E --> F[🔍 Quality Checks]
    
    F -->|OK| G[📝 Status NAO]
    F -->|FAIL| H[🚨 Alerte]
    
    G --> I[📊 Rapport NAO]
    I --> J[💾 Export JSON]
    I --> K[📬 Notification]
    
    H --> K
```

## Composants

### 1. Master Pipeline (`flows/master_pipeline_flow.py`)

Le flow principal qui orchestre toutes les étapes :

| Étape | Description | Retry | Bloquant |
|-------|-------------|-------|----------|
| 1. Ingestion APIs | REST Countries + Open-Meteo → DuckDB raw | 2x | Non |
| 2. dbt run | Staging + Analytics models | Non | Oui |
| 3. dbt test | Tests SQL qualité | Non | Non |
| 4. Quality checks | Checks custom Python | Non | Non |
| 5. Status NAO | Écrire timestamp mise à jour | 2x | Non |
| 6. Rapport NAO | Exécuter requêtes du template | Non | Non |
| 7. Notification | Log + fichier métriques | Non | Non |

### 2. NAO Integration (`flows/nao_integration_flow.py`)

Subflow dédié à la génération de rapports :

1. Charger le template YAML (`nao/automated_reports/daily_report_template.yaml`)
2. Exécuter chaque requête SQL sur DuckDB
3. Formater en texte lisible
4. Sauvegarder en JSON (`data/exports/nao_report_YYYYMMDD.json`)

### 3. NAO Client (`nao/client/nao_client.py`)

Wrapper Python pour interagir avec les données :

- **Mode SQL direct** : `client.execute_sql("SELECT ...")` — pas besoin d'Ollama
- **Mode NLP** : `client.query("Quel est le taux de survie ?")` — utilise Ollama
- **Health check** : `client.health_check()` — vérifie DuckDB + Ollama
- **Logging** : chaque requête est loggée dans `nao/logs/query_logs.jsonl`

### 4. Tasks

| Fichier | Tasks | Description |
|---------|-------|-------------|
| `tasks/nao_tasks.py` | `notify_data_updated`, `generate_nao_report`, `format_report_text`, `save_report` | Génération de rapports |
| `tasks/notification_tasks.py` | `send_alert`, `log_pipeline_metrics`, `send_pipeline_summary` | Alertes et métriques |
| `tasks/quality_checks.py` | `check_row_count`, `check_nulls`, `check_duplicates` | Qualité des données |
| `tasks/dbt_runner.py` | `run_dbt_command`, `parse_dbt_results` | Wrapper dbt |

## Flux de données

```
APIs externes                  DuckDB                      Outputs
─────────────                  ──────                      ───────

REST Countries ──→ raw.countries ──→ stg_countries ──┐
                                                     ├──→ analytics_titanic_enriched
Kaggle CSV ──────→ raw.titanic ───→ stg_titanic ────┤
                                                     ├──→ survival_by_class
                                                     ├──→ passenger_demographics
                                                     └──→ family_analysis
                                                     
Open-Meteo ──────→ raw.weather ───→ stg_weather

                                     │
                                     ▼
                              NAO Rapport (JSON)
                              Pipeline Metrics (JSONL)
```

## Commandes

```bash
# Pipeline complet (ingestion + dbt + qualité + rapport)
make flow-master

# Sans ingestion API (utilise les données existantes)
python flows/master_pipeline_flow.py --skip-api

# Sans rapport NAO
python flows/master_pipeline_flow.py --skip-report

# Rapport NAO seul
make flow-report

# Tester tous les composants
./scripts/test_full_pipeline.sh

# Planifier à 8h/jour (démarre un worker Prefect)
python scripts/schedule_pipeline.py
```

## Scheduling

Le pipeline peut être planifié via Prefect :

```bash
# 1. Démarrer le serveur Prefect (Terminal 1)
make prefect-server

# 2. Démarrer le worker planifié (Terminal 2)
python scripts/schedule_pipeline.py
```

Le schedule est configuré en cron : `0 8 * * *` (8h, Europe/Paris).

## Monitoring

### Fichiers de logs

| Fichier | Contenu |
|---------|---------|
| `nao/logs/query_logs.jsonl` | Historique des requêtes SQL (question, SQL, durée, succès) |
| `nao/logs/pipeline_metrics.jsonl` | Métriques d'exécution (durée, statut, erreurs) |
| `nao/logs/pipeline_status.json` | Dernier statut du pipeline (timestamp, status) |

### Prefect UI

Dashboard à **http://localhost:4200** :
- Flow Runs : historique des exécutions
- Logs : détail de chaque task
- Schedule : prochaines exécutions planifiées

## Troubleshooting

### "DuckDB verrouillée"
Fermer les autres connexions (DBeaver, autre terminal) avant de lancer le pipeline.

### "dbt run failed"
Vérifier que les tables raw existent (`make flow-api` pour les créer).

### "Rapport NAO : table absente"
Certaines tables (countries, weather) nécessitent d'abord l'ingestion API. Lancer `make flow-master` avec `run_api=True`.

### "Ollama non disponible"
Le mode SQL direct du NAOClient fonctionne sans Ollama. Le mode NLP (`client.query()`) nécessite qu'Ollama soit lancé (`ollama serve`).
