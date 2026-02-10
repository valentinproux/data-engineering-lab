# Guide Prefect - Data Engineering Lab

## Qu'est-ce que Prefect ?

**Prefect** est un orchestrateur de workflows Python. Il permet de :
- **Organiser** les pipelines de données en flows et tasks
- **Surveiller** les exécutions via une interface web
- **Planifier** des exécutions automatiques (cron)
- **Gérer les erreurs** avec retry, timeout, notifications
- **Tracer** l'historique de chaque exécution

### Pourquoi Prefect ?

| Sans orchestrateur | Avec Prefect |
|---|---|
| Script Python simple | Flow structuré |
| `print()` pour debugger | Logs centralisés |
| Pas d'historique | Dashboard web |
| Retry manuel | Retry automatique |
| Pas de planification | Cron intégré |

---

## Architecture Prefect

### Concepts clés

```
┌─────────────────────────────────────────┐
│                 FLOW                     │
│  (pipeline = enchaînement de tâches)    │
│                                          │
│  ┌────────┐   ┌────────┐   ┌────────┐  │
│  │ TASK 1 │──▶│ TASK 2 │──▶│ TASK 3 │  │
│  └────────┘   └────────┘   └────────┘  │
│                                          │
│  Un flow peut aussi appeler             │
│  d'autres flows (subflows)              │
└─────────────────────────────────────────┘
```

| Concept | Description | Analogie |
|---------|-------------|----------|
| **Flow** | Pipeline complet | Le plan de la maison |
| **Task** | Une étape du pipeline | Poser une brique |
| **Subflow** | Un flow appelé par un autre | Un sous-traitant |
| **Deployment** | Flow prêt à être planifié | Publier le plan |
| **Work Pool** | Où les flows s'exécutent | Le chantier |

### Les décorateurs

```python
from prefect import flow, task, get_run_logger

@task(name="ma-tache", retries=3, retry_delay_seconds=10)
def ma_tache(param: str) -> str:
    """Une tâche = une unité de travail."""
    logger = get_run_logger()
    logger.info(f"Exécution avec {param}")
    return f"Résultat: {param}"

@flow(name="mon-flow", log_prints=True)
def mon_flow():
    """Un flow = un pipeline qui enchaîne des tâches."""
    result = ma_tache("hello")
    print(f"Résultat : {result}")
```

---

## Structure du projet

```
data-engineering-lab/
├── flows/                          # Flows Prefect
│   ├── __init__.py
│   ├── etl_flow.py                 # ETL simple (read → transform → save)
│   ├── dbt_flow.py                 # Exécution dbt (debug → run → test)
│   └── full_pipeline_flow.py       # Pipeline complet
│
├── tasks/                          # Tasks réutilisables
│   ├── __init__.py
│   ├── data_ingestion.py           # Download CSV, load to DuckDB
│   ├── dbt_runner.py               # Wrapper dbt
│   └── quality_checks.py           # Checks de qualité
│
├── examples/
│   └── run_flow_example.py         # Exemples d'exécution
│
├── prefect.yaml                    # Configuration des déploiements
└── requirements_prefect.txt        # Dépendances Prefect
```

---

## Lancer un flow

### Méthode 1 : Exécution directe (recommandé pour apprendre)

```bash
# Activer l'environnement
source .venv/bin/activate

# Lancer le flow ETL
python flows/etl_flow.py

# Lancer le flow dbt
python flows/dbt_flow.py

# Lancer le pipeline complet
python flows/full_pipeline_flow.py

# Pipeline complet sans dbt
python flows/full_pipeline_flow.py --skip-dbt
```

### Méthode 2 : Via le Makefile

```bash
make flow-etl          # Flow ETL
make flow-dbt          # Flow dbt
make flow-full         # Pipeline complet
```

### Méthode 3 : Depuis Python

```python
from flows.etl_flow import etl_flow

# Exécution avec paramètres par défaut
result = etl_flow()

# Exécution avec paramètres personnalisés
result = etl_flow(
    source_table="raw.titanic",
    target_table="staging.titanic_custom",
)
```

---

## Interface web (Dashboard)

### Démarrer le serveur

```bash
# Terminal 1 : lancer le serveur (il reste ouvert)
make prefect-server
# ou directement :
prefect server start
```

Le dashboard est accessible à **http://localhost:4200**.

### Connecter les flows au serveur

```bash
# Terminal 2 : définir l'URL du serveur
export PREFECT_API_URL=http://127.0.0.1:4200/api

# Puis lancer un flow
python flows/etl_flow.py
```

> **Important** : Le `export PREFECT_API_URL` est inclus dans le Makefile.
> Utilise `make flow-etl` pour que ce soit automatique.

### Ce que montre le dashboard

- **Flow Runs** : Historique de toutes les exécutions
- **Flows** : Liste des flows enregistrés
- **Tasks** : Détail de chaque tâche
- **Logs** : Logs de chaque exécution
- **Timeline** : Visualisation temporelle

---

## Planifier un flow

### Option 1 : Dans le code

```python
from prefect import flow
from prefect.deployments import Deployment
from prefect.server.schemas.schedules import CronSchedule

@flow
def my_flow():
    ...

# Déployer avec un schedule
deployment = Deployment.build_from_flow(
    flow=my_flow,
    name="my-scheduled-flow",
    schedule=CronSchedule(cron="0 6 * * *", timezone="Europe/Paris"),
)
deployment.apply()
```

### Option 2 : Dans prefect.yaml

Décommente les sections `schedule` dans `prefect.yaml` :

```yaml
deployments:
  - name: etl
    entrypoint: flows/etl_flow.py:etl_flow
    schedule:
      cron: "0 6 * * *"           # Tous les jours à 6h
      timezone: "Europe/Paris"
```

Puis déploie :

```bash
prefect deploy --all
```

### Syntaxe Cron

| Expression | Signification |
|------------|---------------|
| `0 6 * * *` | Tous les jours à 6h |
| `0 */2 * * *` | Toutes les 2 heures |
| `0 6 * * 1` | Chaque lundi à 6h |
| `0 6 1 * *` | Le 1er de chaque mois à 6h |
| `*/5 * * * *` | Toutes les 5 minutes |

---

## Gestion des erreurs

### Retry automatique

```python
@task(retries=3, retry_delay_seconds=10)
def fragile_task():
    """Cette task sera retentée 3 fois en cas d'échec."""
    ...
```

### Timeout

```python
from datetime import timedelta

@task(timeout_seconds=300)
def slow_task():
    """Cette task échoue si elle dépasse 5 minutes."""
    ...
```

### Try/except avec logging

```python
@task
def safe_task():
    logger = get_run_logger()
    try:
        result = risky_operation()
        logger.info(f"Succès : {result}")
        return result
    except Exception as e:
        logger.error(f"Erreur : {e}")
        raise  # Re-raise pour que Prefect marque la task comme failed
```

---

## Commandes utiles

### Commandes Prefect CLI

```bash
# Voir les flows
prefect flow ls

# Voir les exécutions
prefect flow-run ls

# Voir les déploiements
prefect deployment ls

# Voir les logs d'une exécution
prefect flow-run inspect <flow-run-id>

# Annuler une exécution
prefect flow-run cancel <flow-run-id>
```

### Commandes du projet

```bash
make prefect-server    # Lancer le serveur Prefect UI
make flow-etl          # Flow ETL
make flow-dbt          # Flow dbt
make flow-full         # Pipeline complet
make flow-example      # Menu d'exemples
```

---

## Troubleshooting

### "Connection failed" au dashboard

Le serveur Prefect doit tourner dans un terminal séparé :

```bash
# Terminal 1
make prefect-server

# Terminal 2
export PREFECT_API_URL=http://127.0.0.1:4200/api
python flows/etl_flow.py
```

### "database is locked" (SQLite)

La base interne de Prefect est parfois verrouillée :

```bash
# Supprimer la base Prefect (pas les données DuckDB !)
rm -rf .prefect/
make prefect-server
```

### "Conflicting lock" (DuckDB)

DBeaver verrouille la base DuckDB. Solutions :
1. Fermer DBeaver
2. Ou déconnecter la base dans DBeaver (clic droit → Disconnect)

### Les flows ne s'affichent pas dans le dashboard

Vérifie que `PREFECT_API_URL` est bien défini :

```bash
echo $PREFECT_API_URL
# Doit afficher : http://127.0.0.1:4200/api
```

### Erreur "ModuleNotFoundError"

Lance les flows depuis la racine du projet :

```bash
cd /Users/proux/Documents/projets/data-engineering-lab
python flows/etl_flow.py
```

---

## Pour aller plus loin

- [Documentation Prefect](https://docs.prefect.io/latest/)
- [Prefect Tutorials](https://docs.prefect.io/latest/tutorial/)
- [Prefect GitHub](https://github.com/PrefectHQ/prefect)
- [Prefect Slack Community](https://prefect.io/slack)
