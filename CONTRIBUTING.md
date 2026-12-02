# Contributing Guide

Merci de contribuer a ce projet !

## Code of Conduct

- Soyez respectueux et constructif
- Accueillez les nouveaux contributeurs
- Documentez vos changements

## Comment contribuer ?

### Signaler un bug

1. Verifier que le bug n'est pas deja signale dans les [Issues](https://github.com/valentinproux/data-engineering-lab/issues)
2. Creer une nouvelle Issue avec :
   - Description claire du probleme
   - Etapes pour reproduire
   - Comportement attendu vs reel
   - Environnement (OS, Python version)

### Proposer une feature

1. Ouvrir une Issue "Feature Request"
2. Decrire le cas d'usage
3. Proposer une approche d'implementation

### Soumettre une Pull Request

```bash
# 1. Fork le projet sur GitHub

# 2. Cloner votre fork
git clone https://github.com/VOTRE_USERNAME/data-engineering-lab.git
cd data-engineering-lab

# 3. Creer une branche
git checkout -b feature/ma-feature

# 4. Faire vos modifications
# ...

# 5. Verifier que tout fonctionne
make test
make dbt-test
./scripts/test_full_pipeline.sh

# 6. Commiter
git add .
git commit -m "Add: description de la feature"

# 7. Push
git push origin feature/ma-feature

# 8. Ouvrir une PR sur GitHub
```

## Standards de code

### Python

- PEP 8 (style guide)
- Type hints sur les signatures de fonctions
- Docstrings pour toutes les fonctions publiques
- Tests unitaires pour les fonctions critiques

### SQL (dbt)

- Noms en `snake_case`
- CTEs pour la lisibilite (pas de sous-requetes imbriquees)
- Commentaires explicatifs
- Tests dbt (not_null, unique, accepted_values)

### Commits

Format : `Type: description courte`

| Type | Usage |
|------|-------|
| `Add:` | Nouvelle fonctionnalite |
| `Fix:` | Correction de bug |
| `Update:` | Mise a jour / amelioration |
| `Docs:` | Documentation |
| `Refactor:` | Refactoring sans changement fonctionnel |
| `Test:` | Ajout ou modification de tests |

Exemples :

```
Add: CoinGecko API ingestion pipeline
Fix: dbt test failing on null embarkation port
Update: master pipeline with Slack notifications
Docs: add SQL query examples for weather data
```

## Structure des fichiers

| Type de fichier | Emplacement |
|----------------|-------------|
| Flow Prefect | `flows/` |
| Task Prefect | `tasks/` |
| Client API | `pipelines/api_ingestion/` |
| Modele dbt | `dbt_project/models/` |
| Test Python | `tests/` |
| Documentation | `docs/` |
| Script utilitaire | `scripts/` |

## Tests

Avant de soumettre une PR, verifier :

```bash
# Tests Python
make test

# Tests dbt
make dbt-test

# Test end-to-end
./scripts/test_full_pipeline.sh
```

## Documentation

Toute nouvelle feature doit inclure :

- Docstring dans le code Python
- Mise a jour du README si applicable
- Documentation dans `docs/` si necessaire
- Mise a jour du Makefile avec une commande `make`
