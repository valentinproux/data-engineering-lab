"""
Flows Prefect - Data Engineering Lab
======================================
Flows d'orchestration pour le pipeline de données.

Flows disponibles :
    - etl_flow          : Pipeline ETL simple (read → transform → save)
    - dbt_flow          : Exécution des modèles dbt (debug → run → test)
    - full_pipeline_flow: Pipeline complet (ingestion → dbt → qualité → notification)

Usage :
    python flows/etl_flow.py
    python flows/dbt_flow.py
    python flows/full_pipeline_flow.py
"""
