# Troubleshooting

Solutions aux problemes courants.

## Table des matieres

- [DuckDB](#duckdb)
- [dbt](#dbt)
- [Prefect](#prefect)
- [NAO / Ollama](#nao--ollama)
- [APIs](#apis)
- [Python / pip](#python--pip)

---

## DuckDB

### "Conflicting lock is held" / "IO Error"

**Cause** : Une autre connexion (DBeaver, autre terminal, notebook) a un verrou exclusif sur la base.

**Solution** :

```bash
# Fermer DBeaver ou tout autre client connecte
# Puis relancer votre commande

# Si le probleme persiste, verifier les processus :
lsof data/warehouse.duckdb
```

### "Table X does not exist"

**Cause** : Les tables staging/analytics n'existent pas encore (dbt pas execute).

**Solution** :

```bash
# Executer dbt pour creer les tables
make dbt-run

# Verifier les tables existantes
duckdb data/warehouse.duckdb -c "
  SELECT table_schema, table_name
  FROM information_schema.tables
  WHERE table_schema IN ('raw','staging','analytics')
  ORDER BY 1,2;
"
```

### "warehouse.duckdb not found"

**Cause** : La base n'a pas ete initialisee.

**Solution** :

```bash
python scripts/setup_duckdb.py
```

---

## dbt

### "Unable to connect to database"

**Cause** : Le chemin vers `warehouse.duckdb` est incorrect dans le profil.

**Solution** :

Le fichier `dbt_project/profiles.yml` utilise un chemin relatif (`../data/warehouse.duckdb`). Verifier :

```bash
cd dbt_project
dbt debug
```

Si ca echoue, verifier que `data/warehouse.duckdb` existe :

```bash
ls -la data/warehouse.duckdb
```

### "Compilation Error" dans un modele

**Cause** : Une table source n'existe pas (par exemple `raw.countries` avant l'ingestion API).

**Solution** :

```bash
# Ingerer les donnees API d'abord
make flow-api

# Puis relancer dbt
make dbt-run
```

### "DuplicateYAMLKeysDeprecation"

**Cause** : Cle dupliquee dans un fichier YAML dbt.

**Solution** : Verifier les fichiers `_staging__sources.yml` et `_staging__models.yml` pour les cles en double.

---

## Prefect

### "Cannot connect to server" / "Connection refused"

**Cause** : Le serveur Prefect n'est pas demarre.

**Solution** :

```bash
# Demarrer le serveur (dans un terminal dedie)
make prefect-server
# → http://localhost:4200
```

### "agent: command not found"

**Cause** : L'agent Prefect n'est pas dans le PATH.

**Solution** :

```bash
source .venv/bin/activate
.venv/bin/prefect agent start -q default
```

### Flow "FAILED" dans le dashboard

**Solution** : Cliquer sur le flow run dans http://localhost:4200 pour voir les logs detailles de chaque task.

---

## NAO / Ollama

### "nao: command not found"

**Cause** : NAO est installe dans un venv dedie (`nao/.venv`), pas le venv principal.

**Solution** :

```bash
# Utiliser le Makefile (qui pointe vers le bon venv)
make nao-debug
make nao-chat

# Ou manuellement :
nao/.venv/bin/nao debug
```

### "Ollama connection failed"

**Cause** : Le service Ollama n'est pas demarre.

**Solution** :

```bash
# Demarrer Ollama
ollama serve &

# Verifier qu'il tourne
curl http://localhost:11434/api/tags

# Verifier les modeles installes
ollama list
```

### NAO affiche du JSON brut au lieu d'executer le SQL

**Cause** : Le modele LLM ne supporte pas bien le tool calling / function calling.

**Solution** : Utiliser `qwen2.5:7b` (meilleur pour le tool use) :

```bash
ollama pull qwen2.5:7b
# Puis selectionner qwen2.5:7b dans l'interface web NAO
```

### "Incorrect API key"

**Cause** : Si vous utilisez un LLM cloud, la cle API est invalide ou absente.

**Solution** : Avec Ollama (local, gratuit), pas besoin de cle API. Si vous voulez utiliser OpenAI/Anthropic, editer `nao/.env`.

### Ports 5005/8005 deja utilises

**Cause** : Une instance NAO precedente tourne encore.

**Solution** :

```bash
# Tuer les processus sur ces ports
lsof -ti:5005 -ti:8005 | xargs kill -9

# Relancer
make nao-chat
```

---

## APIs

### REST Countries : "400 Bad Request"

**Cause** : Trop de champs demandes dans le parametre `fields` (limite a 10).

**Solution** : Deja corrige dans le code. Si le probleme persiste :

```bash
# Tester l'API manuellement
curl "https://restcountries.com/v3.1/all?fields=name,capital,population,region,languages"
```

### Open-Meteo : "400 Bad Request"

**Cause** : Dates hors de portee (l'API /forecast couvre ~16 jours dans le futur).

**Solution** : Utiliser des dates recentes :

```bash
python flows/api_ingestion_flow.py
# Les dates sont automatiquement ajustees
```

### "SSL Certificate Error" / "Connection timeout"

**Cause** : Probleme reseau ou certificat SSL.

**Solution** :

```bash
# Installer les certificats (macOS)
/Applications/Python\ 3.*/Install\ Certificates.command

# Ou ignorer le SSL (dev seulement)
pip install --trusted-host pypi.org --trusted-host files.pythonhosted.org <package>
```

---

## Python / pip

### "ModuleNotFoundError: No module named 'X'"

**Cause** : L'environnement virtuel n'est pas active.

**Solution** :

```bash
source .venv/bin/activate
which python  # Doit pointer vers .venv/bin/python
```

### "urllib3 v2 only supports OpenSSL 1.1.1+"

**Cause** : Python systeme (3.9) utilise LibreSSL au lieu d'OpenSSL. Warning sans impact.

**Solution** : Ignorer ce warning, ou installer Python via Homebrew :

```bash
brew install python
```

### "pip install" tres lent ou echoue

**Solution** :

```bash
pip install --upgrade pip
pip install -r requirements.txt --no-cache-dir
```

---

## Besoin d'aide ?

Si aucune solution ci-dessus ne resout votre probleme :

1. Verifier les logs dans `nao/logs/`
2. Consulter le dashboard Prefect : http://localhost:4200
3. Ouvrir une [Issue](https://github.com/valentinproux/data-engineering-lab/issues) sur GitHub
