"""
Pipelines Prefect - Data Engineering Lab
==========================================
Orchestration des pipelines de données avec Prefect.

Flows disponibles :
    - etl_pipeline      : Pipeline ETL complet (raw → staging → analytics)
    - dbt_pipeline      : Exécution des modèles dbt
    - quality_pipeline  : Vérifications de qualité des données
    - master_pipeline   : Orchestre tous les flows dans l'ordre
"""
