"""
Exemple d'exécution de flows Prefect
========================================
Ce fichier montre comment importer et exécuter les flows.

Usage :
    cd /Users/proux/Documents/projets/data-engineering-lab
    python examples/run_flow_example.py

Prérequis :
    1. Environnement virtuel activé : source .venv/bin/activate
    2. (Optionnel) Serveur Prefect lancé : prefect server start
"""

import sys
from pathlib import Path

# Ajouter la racine du projet au path pour les imports
project_root = str(Path(__file__).resolve().parent.parent)
sys.path.insert(0, project_root)


def example_1_etl_flow():
    """
    Exemple 1 : Exécuter le flow ETL simple.

    Ce flow :
    - Lit raw.titanic depuis DuckDB
    - Ajoute des colonnes (age_group, family_size, etc.)
    - Sauvegarde dans staging.titanic_test
    """
    print("\n" + "=" * 60)
    print("  EXEMPLE 1 : ETL Flow")
    print("=" * 60)

    from flows.etl_flow import etl_flow

    # Exécution avec les paramètres par défaut
    result = etl_flow()

    print(f"\nRésultat : {result}")
    return result


def example_2_dbt_flow():
    """
    Exemple 2 : Exécuter le flow dbt.

    Ce flow :
    - Vérifie la connexion (dbt debug)
    - Exécute les modèles (dbt run)
    - Lance les tests (dbt test)
    """
    print("\n" + "=" * 60)
    print("  EXEMPLE 2 : dbt Flow")
    print("=" * 60)

    from flows.dbt_flow import dbt_flow

    # Exécution de tous les modèles
    result = dbt_flow()

    # Ou : exécuter seulement le staging
    # result = dbt_flow(select="stg_titanic")

    # Ou : sauter les tests
    # result = dbt_flow(skip_tests=True)

    print(f"\nRésultat : {result['status']}")
    return result


def example_3_full_pipeline():
    """
    Exemple 3 : Exécuter le pipeline complet.

    Ce flow orchestre :
    1. Vérification des données sources
    2. Exécution dbt
    3. Checks de qualité
    4. Notification
    """
    print("\n" + "=" * 60)
    print("  EXEMPLE 3 : Full Pipeline Flow")
    print("=" * 60)

    from flows.full_pipeline_flow import full_pipeline_flow

    # Exécution complète
    result = full_pipeline_flow()

    # Ou : sans dbt (pour tester plus vite)
    # result = full_pipeline_flow(skip_dbt=True)

    print(f"\nRésultat : {result['status']}")
    return result


def example_4_individual_tasks():
    """
    Exemple 4 : Utiliser les tasks individuellement (hors flow).

    Les tasks Prefect peuvent être appelées seules via .fn()
    pour du debug ou des tests rapides.
    """
    print("\n" + "=" * 60)
    print("  EXEMPLE 4 : Tasks individuelles")
    print("=" * 60)

    from tasks.quality_checks import check_row_count, check_nulls, check_duplicates

    # Appeler les tasks directement avec .fn() (hors contexte Prefect)
    print("\n--- Check row count ---")
    ok = check_row_count.fn("raw.titanic", expected_min=800)
    print(f"  Row count >= 800 : {ok}")

    print("\n--- Check nulls ---")
    ok = check_nulls.fn("raw.titanic", "PassengerId")
    print(f"  PassengerId no nulls : {ok}")

    print("\n--- Check duplicates ---")
    ok = check_duplicates.fn("raw.titanic", "PassengerId")
    print(f"  PassengerId no dupes : {ok}")


# ─── Menu principal ──────────────────────────────────────────
if __name__ == "__main__":
    examples = {
        "1": ("ETL Flow (simple)", example_1_etl_flow),
        "2": ("dbt Flow", example_2_dbt_flow),
        "3": ("Full Pipeline", example_3_full_pipeline),
        "4": ("Tasks individuelles", example_4_individual_tasks),
    }

    print("=" * 60)
    print("  DATA ENGINEERING LAB - Exemples Prefect")
    print("=" * 60)
    print()

    for key, (name, _) in examples.items():
        print(f"  {key}. {name}")

    print()
    choice = input("Choix (1-4, ou 'all') : ").strip()

    if choice == "all":
        for key, (name, func) in examples.items():
            func()
    elif choice in examples:
        examples[choice][1]()
    else:
        print("Choix invalide. Lance avec : python examples/run_flow_example.py")
