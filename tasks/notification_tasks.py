"""
Tasks de notification
======================
Tâches Prefect pour envoyer des alertes et notifications.

En production, ces tâches enverraient des messages via Slack, email, etc.
Pour ce projet d'apprentissage, elles loggent les messages et écrivent
dans un fichier d'historique.

Usage dans un flow :
    from tasks.notification_tasks import send_alert, log_pipeline_metrics
"""

import json
from pathlib import Path
from datetime import datetime
from typing import Optional

from prefect import task, get_run_logger

# ─── Configuration ───────────────────────────────────────────
PROJECT_ROOT = Path(__file__).resolve().parent.parent
METRICS_LOG = PROJECT_ROOT / "nao" / "logs" / "pipeline_metrics.jsonl"


@task(name="send-alert")
def send_alert(
    message: str,
    level: str = "info",
    channel: str = "log",
) -> bool:
    """
    Envoyer une alerte/notification.

    En production : Slack webhook, email SMTP, PagerDuty, etc.
    Ici : log dans la console + fichier.

    Args:
        message: Contenu de l'alerte.
        level: Niveau (info, warning, error, critical).
        channel: Canal d'envoi (log, slack, email).

    Returns:
        True si l'envoi a réussi.
    """
    logger = get_run_logger()

    icons = {
        "info": "ℹ️",
        "warning": "⚠️",
        "error": "❌",
        "critical": "🚨",
        "success": "✅",
    }
    icon = icons.get(level, "📬")
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # Toujours logger
    log_msg = f"{icon} [{level.upper()}] {message}"
    if level in ("error", "critical"):
        logger.error(log_msg)
    elif level == "warning":
        logger.warning(log_msg)
    else:
        logger.info(log_msg)

    # Écrire dans le fichier de métriques
    try:
        METRICS_LOG.parent.mkdir(parents=True, exist_ok=True)
        entry = {
            "timestamp": timestamp,
            "type": "alert",
            "level": level,
            "channel": channel,
            "message": message,
        }
        with open(METRICS_LOG, "a") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except Exception as e:
        logger.warning(f"Impossible de logger l'alerte: {e}")

    # En production, envoyer via le canal configuré
    if channel == "slack":
        logger.info("  (Slack webhook : non configuré en dev)")
    elif channel == "email":
        logger.info("  (Email SMTP : non configuré en dev)")

    return True


@task(name="log-pipeline-metrics")
def log_pipeline_metrics(
    pipeline_name: str,
    status: str,
    duration_seconds: float,
    steps: Optional[dict] = None,
    errors: Optional[list] = None,
) -> None:
    """
    Logger les métriques d'exécution du pipeline.

    Args:
        pipeline_name: Nom du pipeline.
        status: SUCCESS, PARTIAL, FAILED.
        duration_seconds: Durée totale en secondes.
        steps: Détails par étape.
        errors: Liste des erreurs rencontrées.
    """
    logger = get_run_logger()

    metrics = {
        "timestamp": datetime.now().isoformat(),
        "type": "pipeline_run",
        "pipeline": pipeline_name,
        "status": status,
        "duration_seconds": round(duration_seconds, 2),
        "steps": steps or {},
        "errors": errors or [],
    }

    # Logger dans la console
    icon = {"SUCCESS": "✅", "PARTIAL": "⚠️", "FAILED": "❌"}.get(status, "ℹ️")
    logger.info(f"{icon} Pipeline '{pipeline_name}' : {status} en {duration_seconds:.1f}s")

    # Écrire dans le fichier JSONL
    try:
        METRICS_LOG.parent.mkdir(parents=True, exist_ok=True)
        with open(METRICS_LOG, "a") as f:
            f.write(json.dumps(metrics, ensure_ascii=False, default=str) + "\n")
        logger.info(f"📊 Métriques sauvegardées : {METRICS_LOG}")
    except Exception as e:
        logger.warning(f"Impossible de logger les métriques: {e}")


@task(name="send-pipeline-summary")
def send_pipeline_summary(
    pipeline_name: str,
    status: str,
    details: dict,
    report_path: Optional[str] = None,
) -> None:
    """
    Envoyer le résumé complet d'un pipeline.

    Args:
        pipeline_name: Nom du pipeline.
        status: SUCCESS, PARTIAL, FAILED.
        details: Détails de l'exécution.
        report_path: Chemin du rapport généré (optionnel).
    """
    logger = get_run_logger()
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    icons = {"SUCCESS": "✅", "PARTIAL": "⚠️", "FAILED": "❌"}
    icon = icons.get(status, "ℹ️")

    logger.info(f"\n{'=' * 60}")
    logger.info(f"📬 RÉSUMÉ PIPELINE - {pipeline_name}")
    logger.info(f"{'=' * 60}")
    logger.info(f"  {icon} Statut    : {status}")
    logger.info(f"  🕐 Timestamp  : {timestamp}")

    for step_name, step_info in details.items():
        if isinstance(step_info, dict):
            step_status = step_info.get("status", "?")
            logger.info(f"  📦 {step_name:12} : {step_status}")
        else:
            logger.info(f"  📦 {step_name:12} : {step_info}")

    if report_path:
        logger.info(f"  📄 Rapport    : {report_path}")

    logger.info(f"{'=' * 60}")
