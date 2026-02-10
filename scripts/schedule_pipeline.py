"""
Schedule Pipeline - Créer un déploiement Prefect planifié
==========================================================
Ce script crée un déploiement Prefect pour le master pipeline,
planifié à 8h chaque jour (heure de Paris).

Usage :
    python scripts/schedule_pipeline.py

Prérequis :
    - Prefect server doit tourner : prefect server start
    - Le flow doit être accessible
"""

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from prefect.deployments import Deployment
from prefect.server.schemas.schedules import CronSchedule
from flows.master_pipeline_flow import master_pipeline


def create_deployment():
    """Créer et appliquer le déploiement planifié."""

    print("=" * 60)
    print("  SCHEDULE MASTER PIPELINE")
    print("=" * 60)
    print()

    # Schedule : tous les jours à 8h (Europe/Paris)
    schedule = CronSchedule(cron="0 8 * * *", timezone="Europe/Paris")

    # Créer le déploiement
    deployment = Deployment.build_from_flow(
        flow=master_pipeline,
        name="daily-analytics-pipeline",
        schedule=schedule,
        parameters={
            "run_api": True,
            "run_report": True,
        },
        description=(
            "Pipeline quotidien : Ingestion APIs → dbt → Qualité → NAO Rapport. "
            "Exécuté chaque jour à 8h (Europe/Paris)."
        ),
        tags=["production", "daily", "data-engineering-lab"],
        work_queue_name="default",
    )

    print("📋 Déploiement créé :")
    print(f"   Nom      : daily-analytics-pipeline")
    print(f"   Schedule : Tous les jours à 8h (Europe/Paris)")
    print(f"   Flow     : master-data-pipeline")
    print()

    # Appliquer le déploiement (enregistrer dans Prefect)
    deployment.apply()

    print("✅ Déploiement enregistré dans Prefect !")
    print()
    print("Prochaines étapes :")
    print("  1. Lancer le serveur : make prefect-server")
    print("  2. Lancer un agent   : prefect agent start -q default")
    print("  3. Dashboard         : http://localhost:4200")
    print()


if __name__ == "__main__":
    create_deployment()
