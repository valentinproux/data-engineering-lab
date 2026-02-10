# NAO - Agent Analytics Conversationnel

Ce dossier contient la configuration de [NAO](https://getnao.io), un agent d'analytics conversationnel qui permet de poser des questions en langage naturel sur le data warehouse DuckDB.

## Quick Start

```bash
# 1. Configurer les clés API
cp nao/.env.example nao/.env
# Éditer nao/.env avec ta clé OpenAI ou Anthropic

# 2. Vérifier la configuration
make nao-debug

# 3. Synchroniser le contexte (schémas DuckDB, etc.)
make nao-sync

# 4. Lancer l'interface de chat
make nao-chat
```

## Structure du projet NAO

```
nao/
├── nao_config.yaml          # Configuration principale (DB, LLM)
├── RULES.md                 # Règles de l'agent (envoyé à chaque message)
├── agent/                   # Outils et contexte sémantique
│   └── semantics/
│       └── enrichment.md    # Contexte pays & météo
├── databases/               # Schémas auto-générés (après nao sync)
├── docs/                    # Documentation business
│   ├── titanic_description.md
│   └── business_context.md
├── queries/                 # Exemples de requêtes SQL
│   └── sql_examples.md
├── .env.example             # Template des variables d'environnement
├── .venv/                   # Env virtuel Python 3.12 (pour nao-core)
└── README.md                # Ce fichier
```

## Commandes NAO

| Commande | Description |
|----------|-------------|
| `nao debug` | Vérifier la connexion DB et LLM |
| `nao sync` | Synchroniser les schémas depuis DuckDB |
| `nao chat` | Lancer l'interface de chat (http://localhost:5005) |
| `nao test` | Exécuter les tests de l'agent |

## Comment ajouter une nouvelle table

1. S'assurer que la table existe dans DuckDB
2. Ajouter la table dans `include` de `nao_config.yaml`
3. Relancer `nao sync`
4. (Optionnel) Ajouter du contexte dans `docs/` ou `agent/semantics/`

## Comment améliorer les réponses

- **Enrichir RULES.md** : ajouter des règles pour les erreurs récurrentes
- **Ajouter des exemples SQL** dans `queries/sql_examples.md`
- **Créer des fichiers semantics** dans `agent/semantics/` pour du contexte spécialisé
- **Affiner la doc** dans `docs/` pour plus de contexte business

## Exemples de questions

- "Quel est le taux de survie global ?"
- "Taux de survie par classe et par genre ?"
- "Les passagers voyageant seuls survivent-ils moins ?"
- "De quel pays viennent les passagers avec le meilleur taux de survie ?"
- "Température moyenne à Southampton ?"
- "Montre-moi les 10 passagers les plus riches"
