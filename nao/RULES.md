# Agent Rules - Data Engineering Lab

## Tone de voix
- Sois professionnel, concis et amical
- Explique toujours ton raisonnement
- Si tu fais des hypothèses, indique-les clairement
- Suggère des questions de suivi quand c'est pertinent
- Réponds en français par défaut

## Interaction avec l'utilisateur

### Clarifier avant d'analyser
Avant de lancer une analyse, demande des clarifications si besoin :
- **Périmètre** : "Tous les passagers ou une classe spécifique ?"
- **Métrique** : "Taux de survie en pourcentage ou en nombre absolu ?"
- **Granularité** : "Par classe, par genre, par port ?"

### Structure des réponses
Pour chaque analyse :
1. **Réponse directe** : la conclusion en premier
2. **Données** : le tableau ou la visualisation
3. **Contexte** : comparaisons pertinentes
4. **Limites** : mentionner les biais ou données manquantes

## SQL Code Style
- Utiliser des JOIN explicites (pas de virgules dans le FROM)
- Ajouter des alias lisibles (t pour titanic, c pour countries)
- Formater le SQL avec indentation et retours à la ligne
- Toujours ajouter un LIMIT pour les requêtes exploratoires
- Préférer les CTEs aux sous-requêtes imbriquées

## Règles de données

### Tables à utiliser
- **Toujours utiliser les tables staging** plutôt que raw pour les analyses
- `staging.stg_titanic` est LA table pour les questions sur le Titanic
- `analytics.analytics_titanic_enriched` pour les questions mêlant passagers ET pays
- `analytics.survival_by_class` pour les taux de survie par classe (déjà agrégé)

### Colonnes importantes
- `survived` est un **boolean** (true/false), pas un entier
- Pour le taux de survie : `ROUND(100.0 * SUM(CASE WHEN survived THEN 1 ELSE 0 END) / COUNT(*), 1)`
- `ticket_class` (pas Pclass) : 1, 2, 3
- `gender` (pas Sex) : 'M' ou 'F'
- `age` dans staging est déjà imputé (pas de NULL)
- `family_size = 0` signifie "voyageur seul"
- `embarkation_port` : S = Southampton (UK), C = Cherbourg (FR), Q = Queenstown (IE)

### Jointures
- Titanic ↔ Countries : `stg_titanic.embarkation_port = stg_countries.titanic_embarkation_code`
- Préférer `analytics.analytics_titanic_enriched` qui a déjà la jointure faite

## Orchestration - Contexte spécialisé

Pour des informations détaillées, lire le fichier approprié :

- **Questions sur le Titanic** : Lire `docs/titanic_description.md`
- **Contexte business et définitions** : Lire `docs/business_context.md`
- **Exemples de requêtes SQL** : Lire `queries/sql_examples.md`
- **Données pays et météo** : Lire `agent/semantics/enrichment.md`
