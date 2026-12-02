# Setup Guide - Installation complete

Ce guide vous accompagne etape par etape pour installer et configurer le projet.

## Sommaire

1. [Prerequis](#1-prerequis)
2. [Installation systeme](#2-installation-systeme)
3. [Clone et environnement Python](#3-clone-et-environnement-python)
4. [Initialisation DuckDB](#4-initialisation-duckdb)
5. [Configuration dbt](#5-configuration-dbt)
6. [Configuration Prefect](#6-configuration-prefect)
7. [Configuration NAO (optionnel)](#7-configuration-nao-optionnel)
8. [Verification](#8-verification)
9. [Premiers pas](#9-premiers-pas)

---

## 1. Prerequis

### Systeme d'exploitation

- macOS (teste sur Apple Silicon M4)
- Linux (Ubuntu/Debian)
- Windows (utiliser WSL2)

### Logiciels requis

| Logiciel | Version min. | Verification |
|----------|-------------|--------------|
| Python | 3.9+ | `python3 --version` |
| Git | 2.x | `git --version` |
| pip | 21+ | `pip --version` |

### Logiciels optionnels

| Logiciel | Usage | Installation |
|----------|-------|-------------|
| Homebrew | Package manager (macOS) | [brew.sh](https://brew.sh) |
| Ollama | LLM local pour NAO | `brew install ollama` |
| DBeaver | GUI pour explorer DuckDB | `brew install --cask dbeaver-community` |

---

## 2. Installation systeme

### macOS

```bash
# Installer Homebrew (si pas deja fait)
/bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"

# Python (si pas deja installe)
brew install python

# Optionnel : Ollama pour l'agent IA
brew install ollama
```

### Linux (Ubuntu/Debian)

```bash
sudo apt update
sudo apt install python3 python3-venv python3-pip git curl

# Optionnel : Ollama
curl -fsSL https://ollama.ai/install.sh | sh
```

---

## 3. Clone et environnement Python

```bash
# Cloner le projet
git clone https://github.com/valentinproux/data-engineering-lab.git
cd data-engineering-lab

# Creer l'environnement virtuel
python3 -m venv .venv

# Activer l'environnement
source .venv/bin/activate    # macOS / Linux
# .venv\Scripts\activate     # Windows

# Verifier
which python
# Doit afficher : .../data-engineering-lab/.venv/bin/python

# Mettre a jour pip
pip install --upgrade pip

# Installer les dependances
pip install -r requirements.txt
```

**Verifier l'installation :**

```bash
python -c "import duckdb, dbt, prefect, pandas; print('OK')"
```

---

## 4. Initialisation DuckDB

```bash
# Creer la base DuckDB avec le dataset Titanic
python scripts/setup_duckdb.py
```

Cela cree `data/warehouse.duckdb` avec :
- Schema `raw` et table `raw.titanic` (891 lignes)
- Les schemas `staging` et `analytics` seront crees par dbt

**Verifier :**

```bash
python -c "
import duckdb
conn = duckdb.connect('data/warehouse.duckdb', read_only=True)
print(conn.execute('SELECT COUNT(*) FROM raw.titanic').fetchone())
conn.close()
"
# Doit afficher : (891,)
```

---

## 5. Configuration dbt

Le fichier `dbt_project/profiles.yml` utilise un chemin relatif, donc **aucune configuration supplementaire n'est necessaire**.

```bash
# Verifier la connexion
cd dbt_project
dbt debug
# Doit afficher : "All checks passed!"

# Executer les modeles (staging + analytics)
dbt run

# Lancer les tests
dbt test

# Revenir a la racine
cd ..
```

**Resultat attendu de `dbt run` :**

```
Completed successfully
Done. PASS=7 WARN=0 ERROR=0 SKIP=0 TOTAL=7
```

Ou via le Makefile :

```bash
make dbt-run
make dbt-test
```

---

## 6. Configuration Prefect

Prefect est configure pour fonctionner en mode local (pas besoin de serveur cloud).

```bash
# Verifier l'installation
prefect version

# (Optionnel) Lancer le serveur Prefect pour le dashboard
make prefect-server
# → Dashboard : http://localhost:4200
```

**Tester un flow :**

```bash
# Flow ETL simple
make flow-etl

# Pipeline complet (sans ingestion API)
make flow-full
```

---

## 7. Configuration NAO (optionnel)

NAO est l'agent conversationnel IA. Il necessite :
- Python 3.10+ (un venv dedie est cree automatiquement)
- Ollama (LLM local, gratuit)

### Etape 1 : Installer et configurer Ollama

```bash
# Installer
brew install ollama    # macOS
# curl -fsSL https://ollama.ai/install.sh | sh  # Linux

# Demarrer le service
ollama serve &

# Telecharger un modele (qwen2.5 recommande pour le tool calling)
ollama pull qwen2.5:7b

# Verifier
ollama list
```

### Etape 2 : Installer NAO

```bash
# Le script cree un venv Python 3.12 dedie dans nao/.venv
bash scripts/setup_nao.sh
```

### Etape 3 : Verifier

```bash
make nao-debug    # Tester connexion DuckDB + LLM
make nao-sync     # Synchroniser les schemas
```

### Etape 4 : Lancer l'interface

```bash
make nao-chat
# → http://localhost:5005
```

Poser une question : "Quel est le taux de survie par classe ?"

---

## 8. Verification

### Script automatique

```bash
chmod +x scripts/test_full_pipeline.sh
./scripts/test_full_pipeline.sh
```

### Checklist manuelle

```bash
# 1. Python
source .venv/bin/activate
python --version                     # 3.9+

# 2. DuckDB
ls data/warehouse.duckdb             # Le fichier existe

# 3. dbt
cd dbt_project && dbt debug && cd .. # "All checks passed!"

# 4. Prefect
prefect version                      # 3.x

# 5. Tables
python -c "
import duckdb
conn = duckdb.connect('data/warehouse.duckdb', read_only=True)
tables = conn.execute(\"\"\"
    SELECT table_schema, table_name
    FROM information_schema.tables
    WHERE table_schema IN ('raw','staging','analytics')
    ORDER BY 1,2
\"\"\").fetchall()
for schema, name in tables:
    print(f'  {schema}.{name}')
conn.close()
"
# Doit lister 10 tables (3 raw + 3 staging + 4 analytics)
```

---

## 9. Premiers pas

### Lancer le pipeline complet

```bash
source .venv/bin/activate
make flow-master
```

### Explorer les donnees

```bash
# En ligne de commande
duckdb data/warehouse.duckdb

# Requetes utiles :
# .tables                              -- Lister les tables
# SELECT * FROM analytics.survival_by_class;
# SELECT COUNT(*) FROM staging.stg_titanic;
```

### Avec DBeaver (GUI)

```bash
brew install --cask dbeaver-community
open -a DBeaver
# Nouvelle connexion → DuckDB → Chemin : data/warehouse.duckdb
```

### Poser des questions a NAO

```bash
make nao-chat
# → http://localhost:5005
# "Quel est le taux de survie par classe ?"
# "Combien de passagers voyageaient seuls ?"
# "Quel est l'age moyen par genre ?"
```

---

## Problemes ?

Voir [TROUBLESHOOTING.md](TROUBLESHOOTING.md) pour les solutions aux erreurs courantes.
