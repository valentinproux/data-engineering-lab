# Dataset Titanic

## Contexte historique

Le RMS Titanic a coulé le 15 avril 1912 après avoir heurté un iceberg lors de son voyage inaugural de Southampton à New York. Sur les 2224 passagers et membres d'équipage, environ 1500 ont péri, faisant du naufrage l'une des plus grandes catastrophes maritimes de l'histoire.

Ce dataset contient des informations sur **891 passagers** (sur les ~1300 passagers totaux).

## Métriques clés

| Métrique | Valeur |
|----------|--------|
| Nombre de passagers dans le dataset | 891 |
| Taux de survie global | ~38.4% |
| Taux de survie 1ère classe | ~63% |
| Taux de survie 2ème classe | ~47% |
| Taux de survie 3ème classe | ~24% |
| Taux de survie femmes | ~74% |
| Taux de survie hommes | ~19% |
| Âge moyen | ~29.7 ans |
| Tarif moyen | ~32.2£ |

## Table principale : staging.stg_titanic

C'est la table à utiliser pour toutes les analyses sur le Titanic. Colonnes :

| Colonne | Type | Description |
|---------|------|-------------|
| `passenger_id` | integer | Identifiant unique (1-891) |
| `full_name` | string | Nom complet |
| `title` | string | Titre extrait (Mr, Mrs, Miss, etc.) |
| `title_group` | string | Titre regroupé (Mr, Mrs, Miss, Master, Other) |
| `gender` | string | Genre standardisé : M ou F |
| `age` | float | Âge (imputé par médiane du titre si manquant) |
| `age_was_imputed` | boolean | true si l'âge a été imputé |
| `ticket_class` | integer | Classe du billet : 1, 2 ou 3 |
| `fare_amount` | float | Prix du billet en livres sterling (1912) |
| `embarkation_port` | string | Port : S (Southampton), C (Cherbourg), Q (Queenstown) |
| `siblings_spouses` | integer | Frères/sœurs/conjoints à bord |
| `parents_children` | integer | Parents/enfants à bord |
| `family_size` | integer | Taille famille (0 = seul) |
| `cabin_number` | string | Numéro de cabine (souvent NULL) |
| `has_cabin` | boolean | A une cabine assignée |
| `cabin_deck` | string | Pont (A-G ou Unknown) |
| `survived` | boolean | true = a survécu, false = décédé |

## Ports d'embarquement

| Code | Ville | Pays | % passagers |
|------|-------|------|-------------|
| S | Southampton | Angleterre (UK) | ~72% |
| C | Cherbourg | France | ~19% |
| Q | Queenstown | Irlande | ~9% |

## Questions types

- Quel est le taux de survie par classe ?
- Combien de passagers voyageaient seuls (family_size = 0) ?
- Quel est l'âge moyen par classe ?
- Les femmes ont-elles mieux survécu que les hommes ?
- Quel est le tarif moyen par port d'embarquement ?
- Quel est le taux de survie des enfants (age < 12) ?
