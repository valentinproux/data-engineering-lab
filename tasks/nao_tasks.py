"""
Tasks NAO - Tâches Prefect pour l'agent analytics
===================================================
Tâches pour générer des rapports automatiques via NAO
et logger les métriques de l'agent.

Usage dans un flow :
    from tasks.nao_tasks import generate_report, notify_data_updated
"""

import json
import yaml
import logging
from pathlib import Path
from datetime import datetime
from typing import Optional

from prefect import task, get_run_logger

# ─── Configuration ───────────────────────────────────────────
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = str(PROJECT_ROOT / "data" / "warehouse.duckdb")
NAO_LOG_PATH = PROJECT_ROOT / "nao" / "logs" / "query_logs.jsonl"
STATUS_FILE = PROJECT_ROOT / "nao" / "logs" / "pipeline_status.json"


@task(name="notify-data-updated", retries=2, retry_delay_seconds=5)
def notify_data_updated() -> bool:
    """
    Enregistrer que les données sont à jour pour NAO.

    Écrit un fichier de status avec le timestamp de la dernière
    mise à jour. NAO peut lire ce fichier pour savoir si les
    données sont fraîches.

    Returns:
        True si le fichier a été écrit avec succès.
    """
    logger = get_run_logger()
    logger.info("📝 Mise à jour du status NAO...")

    try:
        STATUS_FILE.parent.mkdir(parents=True, exist_ok=True)
        status = {
            "last_updated": datetime.now().isoformat(),
            "status": "ready",
            "db_path": DB_PATH,
            "message": "Les données ont été mises à jour par le pipeline.",
        }
        STATUS_FILE.write_text(json.dumps(status, indent=2, ensure_ascii=False))
        logger.info(f"✅ Status NAO mis à jour : {STATUS_FILE}")
        return True

    except Exception as e:
        logger.error(f"❌ Erreur mise à jour status : {e}")
        return False


@task(name="load-report-template")
def load_report_template(template_path: Optional[str] = None) -> dict:
    """
    Charger un template de rapport depuis un fichier YAML.

    Args:
        template_path: Chemin vers le YAML. Par défaut : daily_report_template.yaml

    Returns:
        Dictionnaire avec la structure du rapport.
    """
    logger = get_run_logger()

    if template_path is None:
        template_path = str(
            PROJECT_ROOT / "nao" / "automated_reports" / "daily_report_template.yaml"
        )

    logger.info(f"📄 Chargement du template : {template_path}")

    with open(template_path, "r") as f:
        template = yaml.safe_load(f)

    sections = template.get("sections", [])
    total_questions = sum(len(s.get("questions", [])) for s in sections)
    logger.info(
        f"✅ Template chargé : {template['report_name']} "
        f"({len(sections)} sections, {total_questions} questions)"
    )

    return template


@task(name="generate-nao-report")
def generate_nao_report(template: dict) -> dict:
    """
    Générer un rapport en exécutant les requêtes SQL du template.

    Utilise le NAOClient en mode SQL direct (pas besoin d'Ollama).

    Args:
        template: Template de rapport (depuis load_report_template).

    Returns:
        Rapport complet avec questions, SQL, résultats.
    """
    import sys
    sys.path.insert(0, str(PROJECT_ROOT))

    from nao.client import NAOClient

    logger = get_run_logger()
    client = NAOClient()

    report = {
        "name": template.get("report_name", "Report"),
        "generated_at": datetime.now().isoformat(),
        "sections": [],
        "stats": {"total": 0, "success": 0, "failed": 0},
    }

    for section in template.get("sections", []):
        section_result = {
            "name": section["name"],
            "results": [],
        }

        for q in section.get("questions", []):
            report["stats"]["total"] += 1
            question_text = q["question"]
            sql = q["sql"]

            logger.info(f"  📊 {question_text}")

            result = client.execute_sql(sql, question=question_text)

            entry = {
                "question": question_text,
                "sql": sql.strip(),
                "success": result.success,
                "row_count": result.row_count,
                "duration_ms": result.duration_ms,
            }

            if result.success and result.dataframe is not None:
                entry["data"] = result.dataframe.to_dict(orient="records")
                report["stats"]["success"] += 1
                logger.info(
                    f"    ✅ {result.row_count} lignes ({result.duration_ms}ms)"
                )
            else:
                entry["error"] = result.error
                report["stats"]["failed"] += 1
                logger.error(f"    ❌ {result.error}")

            section_result["results"].append(entry)

        report["sections"].append(section_result)

    logger.info(
        f"📋 Rapport généré : {report['stats']['success']}/{report['stats']['total']} "
        f"requêtes réussies"
    )

    return report


@task(name="format-report-text")
def format_report_text(report: dict) -> str:
    """
    Formater un rapport en texte lisible (pour logs, email, Slack).

    Args:
        report: Rapport généré par generate_nao_report.

    Returns:
        Rapport formaté en texte.
    """
    lines = []
    lines.append("=" * 60)
    lines.append(f"  {report['name']}")
    lines.append(f"  Généré le {report['generated_at'][:19]}")
    lines.append("=" * 60)

    for section in report["sections"]:
        lines.append(f"\n--- {section['name']} ---")

        for r in section["results"]:
            lines.append(f"\n  Q: {r['question']}")

            if r["success"] and "data" in r:
                data = r["data"]
                if len(data) == 1:
                    # Résultat simple (une seule ligne)
                    for key, val in data[0].items():
                        lines.append(f"  → {key}: {val}")
                else:
                    # Tableau
                    if data:
                        headers = list(data[0].keys())
                        lines.append("  " + " | ".join(f"{h:>15}" for h in headers))
                        lines.append("  " + "-" * (17 * len(headers)))
                        for row in data[:10]:
                            vals = [str(row.get(h, ""))[:15] for h in headers]
                            lines.append(
                                "  " + " | ".join(f"{v:>15}" for v in vals)
                            )
                        if len(data) > 10:
                            lines.append(f"  ... et {len(data) - 10} lignes de plus")
            else:
                lines.append(f"  → Erreur : {r.get('error', 'inconnu')}")

    stats = report["stats"]
    lines.append(f"\n{'=' * 60}")
    lines.append(
        f"  TOTAL : {stats['success']}/{stats['total']} requêtes OK, "
        f"{stats['failed']} erreur(s)"
    )
    lines.append("=" * 60)

    return "\n".join(lines)


@task(name="save-report")
def save_report(report: dict, output_dir: Optional[str] = None) -> str:
    """
    Sauvegarder le rapport en JSON.

    Args:
        report: Rapport généré.
        output_dir: Dossier de sortie.

    Returns:
        Chemin du fichier sauvegardé.
    """
    logger = get_run_logger()

    if output_dir is None:
        output_dir = str(PROJECT_ROOT / "data" / "exports")

    Path(output_dir).mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filepath = Path(output_dir) / f"nao_report_{timestamp}.json"

    with open(filepath, "w") as f:
        json.dump(report, f, indent=2, ensure_ascii=False, default=str)

    logger.info(f"💾 Rapport sauvegardé : {filepath}")
    return str(filepath)
