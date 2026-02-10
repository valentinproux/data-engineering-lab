"""
NAO Integration Flow - Rapport quotidien automatique
======================================================
Subflow Prefect qui génère un rapport analytics via NAO :

    1. Charger le template de rapport (YAML)
    2. Exécuter les requêtes SQL sur DuckDB
    3. Formater le rapport en texte
    4. Sauvegarder en JSON

Ce flow peut être appelé seul ou comme subflow du master pipeline.

Usage :
    python flows/nao_integration_flow.py
    make flow-report
"""

import sys
from pathlib import Path

# Ajouter la racine du projet au path
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from prefect import flow, get_run_logger

from tasks.nao_tasks import (
    load_report_template,
    generate_nao_report,
    format_report_text,
    save_report,
)


@flow(name="nao-daily-report", log_prints=True)
def nao_daily_report(template_path: str = None) -> dict:
    """
    Générer le rapport quotidien via NAO.

    Args:
        template_path: Chemin vers le template YAML (optionnel).

    Returns:
        Résumé du rapport {name, stats, file, text}.
    """
    print("=" * 60)
    print("  NAO DAILY REPORT")
    print("  Génération automatique du rapport analytics")
    print("=" * 60)

    # 1. Charger le template
    print("\n📄 Chargement du template...")
    template = load_report_template(template_path)

    # 2. Générer le rapport (exécuter les requêtes SQL)
    print("\n📊 Exécution des requêtes...")
    report = generate_nao_report(template)

    # 3. Formater en texte lisible
    print("\n📝 Formatage du rapport...")
    report_text = format_report_text(report)

    # 4. Afficher le rapport
    print("\n" + report_text)

    # 5. Sauvegarder en JSON
    print("\n💾 Sauvegarde...")
    filepath = save_report(report)

    result = {
        "name": report["name"],
        "stats": report["stats"],
        "file": filepath,
        "text": report_text,
    }

    print(f"\n✅ Rapport terminé : {report['stats']['success']}/{report['stats']['total']} OK")
    print(f"   Fichier : {filepath}")

    return result


# ─── Point d'entrée ──────────────────────────────────────────
if __name__ == "__main__":
    template = None
    if len(sys.argv) > 1:
        template = sys.argv[1]

    nao_daily_report(template_path=template)
