"""
NAO Client - Client Python pour requêtes analytics
====================================================
Ce client utilise directement DuckDB pour exécuter des requêtes SQL
prédéfinies ou générées, et Ollama (optionnel) pour le NLP.

Deux modes de fonctionnement :
1. Mode SQL direct : exécuter des requêtes SQL sur DuckDB
2. Mode NLP (si Ollama disponible) : question → SQL → résultat

Usage :
    client = NAOClient()

    # Mode SQL direct
    result = client.execute_sql("SELECT COUNT(*) FROM staging.stg_titanic")

    # Mode NLP (nécessite Ollama)
    result = client.query("Quel est le taux de survie par classe ?")
"""

import json
import logging
import duckdb
import pandas as pd
from pathlib import Path
from datetime import datetime
from dataclasses import dataclass, field
from typing import Optional, Any

logger = logging.getLogger(__name__)

# ─── Configuration ───────────────────────────────────────────
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
DEFAULT_DB_PATH = str(PROJECT_ROOT / "data" / "warehouse.duckdb")
DEFAULT_LOG_PATH = str(PROJECT_ROOT / "nao" / "logs" / "query_logs.jsonl")
OLLAMA_BASE_URL = "http://localhost:11434/v1"
OLLAMA_MODEL = "qwen2.5:7b"


@dataclass
class NAOResponse:
    """Réponse d'une requête NAO."""

    question: str
    sql: str
    dataframe: Optional[pd.DataFrame] = None
    error: Optional[str] = None
    duration_ms: float = 0.0
    success: bool = True
    row_count: int = 0
    column_names: list = field(default_factory=list)

    @property
    def result(self) -> Optional[dict]:
        """Retourne le résultat sous forme de dict (pour sérialisation)."""
        if self.dataframe is not None:
            return self.dataframe.to_dict(orient="records")
        return None

    def to_dict(self) -> dict:
        """Sérialiser la réponse complète."""
        return {
            "question": self.question,
            "sql": self.sql,
            "success": self.success,
            "error": self.error,
            "duration_ms": self.duration_ms,
            "row_count": self.row_count,
            "column_names": self.column_names,
            "result": self.result,
        }

    def __str__(self) -> str:
        if self.success and self.dataframe is not None:
            return (
                f"Question: {self.question}\n"
                f"SQL: {self.sql}\n"
                f"Résultat ({self.row_count} lignes):\n"
                f"{self.dataframe.to_string(index=False)}"
            )
        return f"Question: {self.question}\nErreur: {self.error}"


class NAOClient:
    """
    Client Python pour interagir avec le data warehouse.

    Args:
        db_path: Chemin vers la base DuckDB.
        log_path: Chemin vers le fichier de logs JSONL.
        ollama_url: URL du serveur Ollama.
        model: Modèle Ollama à utiliser.
    """

    def __init__(
        self,
        db_path: Optional[str] = None,
        log_path: Optional[str] = None,
        ollama_url: str = OLLAMA_BASE_URL,
        model: str = OLLAMA_MODEL,
    ):
        self.db_path = db_path or DEFAULT_DB_PATH
        self.log_path = log_path or DEFAULT_LOG_PATH
        self.ollama_url = ollama_url
        self.model = model

        # Créer le dossier de logs
        Path(self.log_path).parent.mkdir(parents=True, exist_ok=True)

    def _get_connection(self, read_only: bool = True) -> duckdb.DuckDBPyConnection:
        """Ouvrir une connexion DuckDB."""
        try:
            return duckdb.connect(self.db_path, read_only=read_only)
        except duckdb.IOException as e:
            if "Conflicting lock" in str(e):
                raise RuntimeError(
                    "Base DuckDB verrouillée ! Ferme les autres connexions."
                ) from e
            raise

    def execute_sql(self, sql: str, question: str = "") -> NAOResponse:
        """
        Exécuter une requête SQL directement sur DuckDB.

        Args:
            sql: Requête SQL à exécuter.
            question: Question d'origine (pour le logging).

        Returns:
            NAOResponse avec le DataFrame résultat.
        """
        start = datetime.now()

        try:
            conn = self._get_connection()
            result = conn.execute(sql)
            df = result.fetchdf()
            conn.close()

            duration = (datetime.now() - start).total_seconds() * 1000

            response = NAOResponse(
                question=question or sql,
                sql=sql,
                dataframe=df,
                duration_ms=round(duration, 1),
                success=True,
                row_count=len(df),
                column_names=list(df.columns),
            )

            self._log_query(response)
            return response

        except Exception as e:
            duration = (datetime.now() - start).total_seconds() * 1000
            response = NAOResponse(
                question=question or sql,
                sql=sql,
                error=str(e),
                duration_ms=round(duration, 1),
                success=False,
            )
            self._log_query(response)
            return response

    def query(self, question: str) -> NAOResponse:
        """
        Poser une question en langage naturel.

        Utilise Ollama pour convertir la question en SQL,
        puis exécute le SQL sur DuckDB.

        Args:
            question: Question en langage naturel.

        Returns:
            NAOResponse avec le SQL généré et le résultat.
        """
        logger.info(f"Question: {question}")

        # Générer le SQL via Ollama
        try:
            sql = self._generate_sql(question)
            logger.info(f"SQL généré: {sql}")
        except Exception as e:
            logger.error(f"Erreur génération SQL: {e}")
            return NAOResponse(
                question=question,
                sql="",
                error=f"Erreur LLM: {e}",
                success=False,
            )

        # Exécuter le SQL
        return self.execute_sql(sql, question=question)

    def _generate_sql(self, question: str) -> str:
        """
        Générer une requête SQL à partir d'une question en langage naturel.

        Utilise l'API compatible OpenAI d'Ollama.

        Args:
            question: Question en langage naturel.

        Returns:
            Requête SQL générée.
        """
        import requests

        # Charger le contexte depuis RULES.md
        rules_path = PROJECT_ROOT / "nao" / "RULES.md"
        rules_content = ""
        if rules_path.exists():
            rules_content = rules_path.read_text()

        # Prompt système avec le contexte
        system_prompt = f"""Tu es un analyste de données expert en SQL (DuckDB).
Tu génères UNIQUEMENT la requête SQL, sans explication, sans markdown, sans ```.

Contexte du data warehouse :
{rules_content}

Tables disponibles :
- staging.stg_titanic : passagers du Titanic (passenger_id, full_name, title, gender M/F, age, ticket_class 1/2/3, fare_amount, embarkation_port S/C/Q, family_size, survived boolean)
- staging.stg_countries : pays (~250, country_code_2, country_name, capital_city, population, region, titanic_embarkation_code)
- staging.stg_weather : météo des ports (port_city, weather_date, temp_max_celsius, temp_min_celsius, precipitation_mm, wind_max_kmh)
- analytics.survival_by_class : taux de survie par classe (ticket_class, total_passengers, survivors, survival_rate_pct)
- analytics.analytics_titanic_enriched : titanic + pays d'embarquement (dénormalisé)

Règles :
- survived est un BOOLEAN (true/false), pas un entier
- Pour le taux de survie : ROUND(100.0 * SUM(CASE WHEN survived THEN 1 ELSE 0 END) / COUNT(*), 1)
- Utiliser les tables staging, pas raw
- Ajouter LIMIT 100 pour les requêtes exploratoires
"""

        response = requests.post(
            f"{self.ollama_url}/chat/completions",
            json={
                "model": self.model,
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": question},
                ],
                "temperature": 0.1,
            },
            timeout=60,
        )
        response.raise_for_status()
        data = response.json()

        sql = data["choices"][0]["message"]["content"].strip()

        # Nettoyer le SQL (enlever markdown si présent)
        if sql.startswith("```"):
            lines = sql.split("\n")
            sql = "\n".join(lines[1:-1] if lines[-1] == "```" else lines[1:])
        sql = sql.strip().rstrip(";") + ";"

        return sql

    def get_tables(self) -> pd.DataFrame:
        """Lister toutes les tables du data warehouse."""
        sql = """
        SELECT table_schema, table_name, 
               table_schema || '.' || table_name as full_name
        FROM information_schema.tables
        WHERE table_schema IN ('raw', 'staging', 'analytics')
        ORDER BY table_schema, table_name
        """
        return self.execute_sql(sql, "Lister les tables").dataframe

    def get_row_counts(self) -> dict:
        """Compter les lignes de chaque table."""
        tables = self.get_tables()
        counts = {}
        if tables is not None:
            for _, row in tables.iterrows():
                name = row["full_name"]
                result = self.execute_sql(
                    f"SELECT COUNT(*) as cnt FROM {name}"
                )
                if result.success and result.dataframe is not None:
                    counts[name] = result.dataframe.iloc[0]["cnt"]
        return counts

    def health_check(self) -> dict:
        """
        Vérifier l'état du système (DuckDB + Ollama).

        Returns:
            Dict avec le status de chaque composant.
        """
        status = {"duckdb": False, "ollama": False, "tables": 0}

        # Test DuckDB
        try:
            conn = self._get_connection()
            conn.execute("SELECT 1")
            conn.close()
            status["duckdb"] = True
        except Exception as e:
            status["duckdb_error"] = str(e)

        # Test Ollama
        try:
            import requests

            resp = requests.get(
                self.ollama_url.replace("/v1", "") + "/api/tags",
                timeout=5,
            )
            status["ollama"] = resp.status_code == 200
            if status["ollama"]:
                models = [m["name"] for m in resp.json().get("models", [])]
                status["ollama_models"] = models
        except Exception as e:
            status["ollama_error"] = str(e)

        # Compter les tables
        try:
            tables = self.get_tables()
            if tables is not None:
                status["tables"] = len(tables)
        except Exception:
            pass

        return status

    def _log_query(self, response: NAOResponse) -> None:
        """Écrire une entrée de log dans le fichier JSONL."""
        try:
            entry = {
                "timestamp": datetime.now().isoformat(),
                "question": response.question,
                "sql": response.sql,
                "success": response.success,
                "row_count": response.row_count,
                "duration_ms": response.duration_ms,
                "error": response.error,
            }
            with open(self.log_path, "a") as f:
                f.write(json.dumps(entry, ensure_ascii=False) + "\n")
        except Exception as e:
            logger.warning(f"Impossible de logger la requête: {e}")
