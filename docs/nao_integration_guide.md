# Guide d'intégration NAO

## Qu'est-ce que NAO ?

[NAO](https://getnao.io) est un framework open-source pour construire et déployer des agents analytics. Il permet de poser des questions en langage naturel sur vos données : NAO génère le SQL, l'exécute, et affiche les résultats.

NAO se compose de :
- **nao-core** : CLI pour créer et gérer le contexte de l'agent (`nao init`, `nao sync`, `nao debug`, `nao chat`)
- **nao chat UI** : Interface web de chat (http://localhost:5005)

## Architecture

```
┌───────────────────────────────────────────────────┐
│                    Utilisateur                     │
│          "Quel est le taux de survie ?"           │
└───────────────┬───────────────────────────────────┘
                │
                ▼
┌───────────────────────────────────────────────────┐
│              NAO Chat UI (:5005)                   │
└───────────────┬───────────────────────────────────┘
                │
                ▼
┌───────────────────────────────────────────────────┐
│                   NAO Core                         │
│  ┌──────────┐  ┌──────────┐  ┌───────────────┐   │
│  │ Context  │  │   LLM    │  │ SQL Generator │   │
│  │ (RULES,  │  │ (OpenAI/ │  │  & Executor   │   │
│  │ docs,    │  │ Claude)  │  │               │   │
│  │ schemas) │  └──────────┘  └───────────────┘   │
│  └──────────┘                                     │
└───────────────┬───────────────────────────────────┘
                │
                ▼
┌───────────────────────────────────────────────────┐
│              DuckDB (warehouse.duckdb)             │
│  ┌─────────┐  ┌───────────┐  ┌──────────────┐    │
│  │   raw   │  │  staging  │  │  analytics   │    │
│  └─────────┘  └───────────┘  └──────────────┘    │
└───────────────────────────────────────────────────┘
```

## Installation

### Prérequis

- **Python 3.10+** (NAO ne fonctionne pas avec Python 3.9)
- DuckDB avec des données chargées (`make init-db && make flow-api`)
- Une clé API LLM (OpenAI ou Anthropic)

> **Note** : Le projet principal utilise Python 3.9. NAO a son propre venv dans `nao/.venv` avec Python 3.12.

### Étape 1 : Installer NAO

Le venv Python 3.12 et nao-core sont déjà installés dans `nao/.venv`. Si besoin de réinstaller :

```bash
# Via le script de setup
chmod +x scripts/setup_nao.sh
./scripts/setup_nao.sh

# Ou manuellement
python3.12 -m venv nao/.venv
nao/.venv/bin/pip install nao-core
```

### Étape 2 : Configurer la clé API

```bash
cp nao/.env.example nao/.env
```

Éditer `nao/.env` avec ta clé :

```env
OPENAI_API_KEY=sk-proj-...
# ou
ANTHROPIC_API_KEY=sk-ant-...
```

Puis mettre à jour `nao_config.yaml` si tu utilises Anthropic :

```yaml
llm:
  provider: anthropic
  api_key: {{ env('ANTHROPIC_API_KEY') }}
```

### Étape 3 : Vérifier la configuration

```bash
make nao-debug
```

Cette commande vérifie :
- La connexion DuckDB fonctionne
- La clé API LLM est valide
- Les fichiers de configuration sont corrects

### Étape 4 : Synchroniser le contexte

```bash
make nao-sync
```

Cela va :
1. Se connecter à DuckDB
2. Extraire les schémas des tables incluses
3. Sauvegarder les métadonnées dans `databases/`

### Étape 5 : Lancer le chat

```bash
make nao-chat
```

Ouvrir http://localhost:5005 dans le navigateur.

## Structure du contexte NAO

```
nao/
├── nao_config.yaml          # Config principale (DB + LLM)
├── RULES.md                 # Règles de l'agent (envoyé à chaque message)
├── agent/
│   └── semantics/
│       └── enrichment.md    # Contexte spécialisé pays/météo
├── databases/               # Auto-généré par nao sync
├── docs/
│   ├── titanic_description.md   # Contexte historique et métriques
│   └── business_context.md      # Architecture et définitions
└── queries/
    └── sql_examples.md      # Exemples de requêtes SQL
```

### nao_config.yaml

Configuration centrale : connexion DuckDB, provider LLM, tables à inclure.

### RULES.md

Règles envoyées à l'agent à chaque message. Contient :
- Ton et style de réponse
- Tables à utiliser (staging plutôt que raw)
- Format des calculs (taux de survie, etc.)
- Noms de colonnes corrects
- Instructions d'orchestration (lire tel fichier pour tel sujet)

### docs/

Documentation business que l'agent consulte au besoin :
- **titanic_description.md** : Historique, métriques clés, colonnes
- **business_context.md** : Architecture medallion, définitions métier

### queries/

Exemples de requêtes SQL correctes. L'agent s'en inspire pour générer ses propres requêtes.

### agent/semantics/

Contexte spécialisé par domaine. L'agent le consulte quand les questions portent sur ces sujets.

## Exemples de questions

| Question | Réponse attendue |
|----------|-----------------|
| Combien de passagers ? | 891 |
| Taux de survie global ? | ~38.4% |
| Survie par classe et genre ? | Tableau croisé |
| Port avec le plus de passagers ? | Southampton (S) |
| Pays d'embarquement le plus peuplé ? | United Kingdom |

## Comment ajouter de nouvelles données

1. Créer la table dans DuckDB
2. Ajouter dans `include` de `nao_config.yaml`
3. Relancer `make nao-sync`
4. (Optionnel) Ajouter du contexte dans `docs/` ou `agent/semantics/`
5. (Optionnel) Ajouter des exemples SQL dans `queries/`

## Troubleshooting

### "command not found: nao"

NAO est installé dans `nao/.venv`, pas dans le venv principal. Utiliser les commandes `make nao-*` qui pointent vers le bon binaire.

### "Python 3.10+ required"

NAO requiert Python 3.10+. Installer via Homebrew :
```bash
brew install python@3.12
```

### "Connection error" (DuckDB)

- Vérifier le chemin dans `nao_config.yaml`
- Vérifier que `data/warehouse.duckdb` existe
- Exécuter `make init-db` si nécessaire

### "Invalid API key"

- Vérifier que `nao/.env` contient une clé valide
- Vérifier que le `provider` dans `nao_config.yaml` correspond à la clé

### Requêtes SQL incorrectes

1. Ajouter des exemples dans `queries/sql_examples.md`
2. Ajouter des règles dans `RULES.md`
3. Enrichir les descriptions dans `docs/`
4. Relancer `make nao-sync`

## Commandes NAO

| Commande | Make | Description |
|----------|------|-------------|
| `nao debug` | `make nao-debug` | Vérifier DB + LLM |
| `nao sync` | `make nao-sync` | Synchroniser les schémas |
| `nao chat` | `make nao-chat` | Lancer le chat (localhost:5005) |
| `nao test` | — | Tester les performances de l'agent |
