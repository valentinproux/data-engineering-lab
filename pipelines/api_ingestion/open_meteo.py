"""
Client Open-Meteo API
========================
Récupère les données météo historiques depuis https://api.open-meteo.com
et les charge dans DuckDB (raw.weather).

Inclut des coordonnées pré-configurées pour les 3 ports du Titanic :
    - Southampton (GB) : 50.9097, -1.4044
    - Cherbourg (FR)   : 49.6337, -1.6222
    - Queenstown (IE)  : 51.8503, -8.2943

Usage :
    from pipelines.api_ingestion.open_meteo import OpenMeteoAPI

    api = OpenMeteoAPI()
    df = api.fetch_titanic_ports_weather("2024-01-01", "2024-01-07")
    api.load_to_duckdb(df)
"""

import logging
from pathlib import Path
from typing import Any, Dict, List, Optional

import duckdb
import pandas as pd

from pipelines.api_ingestion.generic_api import GenericAPIClient

logger = logging.getLogger(__name__)

# ─── Configuration ───────────────────────────────────────────
DB_PATH = str(Path(__file__).resolve().parent.parent.parent / "data" / "warehouse.duckdb")
BASE_URL = "https://api.open-meteo.com"

# Ports du Titanic
TITANIC_PORTS = {
    "Southampton": {"latitude": 50.9097, "longitude": -1.4044, "country": "United Kingdom", "code": "S"},
    "Cherbourg": {"latitude": 49.6337, "longitude": -1.6222, "country": "France", "code": "C"},
    "Queenstown": {"latitude": 51.8503, "longitude": -8.2943, "country": "Ireland", "code": "Q"},
}


class OpenMeteoAPI:
    """
    Client pour l'API Open-Meteo (météo historique et prévisions).

    Endpoints utilisés :
        - /v1/forecast  : Prévisions météo
        - /v1/archive   : Données historiques (optionnel)

    Attributes:
        client: Instance de GenericAPIClient.
    """

    def __init__(self) -> None:
        """Initialiser le client Open-Meteo."""
        self.client = GenericAPIClient(
            base_url=BASE_URL,
            timeout=30,
            max_retries=3,
            backoff_factor=1.0,
            rate_limit_delay=0.5,  # API gratuite, soyons poli
        )
        logger.info("OpenMeteoAPI initialisée")

    def fetch_weather(
        self,
        latitude: float,
        longitude: float,
        start_date: str,
        end_date: str,
        daily_vars: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """
        Récupérer les données météo pour une position et période.

        Args:
            latitude: Latitude de la position.
            longitude: Longitude de la position.
            start_date: Date de début (YYYY-MM-DD).
            end_date: Date de fin (YYYY-MM-DD).
            daily_vars: Variables météo journalières à récupérer.
                        Par défaut : température, précipitations, vent.

        Returns:
            Données JSON brutes de l'API.
        """
        if daily_vars is None:
            daily_vars = [
                "temperature_2m_max",
                "temperature_2m_min",
                "precipitation_sum",
                "rain_sum",
                "wind_speed_10m_max",
                "wind_gusts_10m_max",
                "weather_code",
            ]

        params = {
            "latitude": latitude,
            "longitude": longitude,
            "start_date": start_date,
            "end_date": end_date,
            "daily": ",".join(daily_vars),
            "timezone": "Europe/London",
        }

        logger.info(
            f"📥 Météo pour ({latitude}, {longitude}) "
            f"du {start_date} au {end_date}"
        )

        data = self.client.fetch_json("/v1/forecast", params=params)
        return data

    def fetch_weather_for_city(
        self,
        city_name: str,
        latitude: float,
        longitude: float,
        start_date: str,
        end_date: str,
    ) -> pd.DataFrame:
        """
        Récupérer et transformer la météo pour une ville.

        Args:
            city_name: Nom de la ville (ajouté en colonne).
            latitude: Latitude.
            longitude: Longitude.
            start_date: Date début (YYYY-MM-DD).
            end_date: Date fin (YYYY-MM-DD).

        Returns:
            DataFrame avec une ligne par jour.
        """
        raw_data = self.fetch_weather(latitude, longitude, start_date, end_date)
        df = self._transform_to_dataframe(raw_data, city_name)
        return df

    def fetch_titanic_ports_weather(
        self,
        start_date: str,
        end_date: str,
    ) -> pd.DataFrame:
        """
        Récupérer la météo des 3 ports du Titanic.

        Args:
            start_date: Date début (YYYY-MM-DD).
            end_date: Date fin (YYYY-MM-DD).

        Returns:
            DataFrame combiné avec la météo des 3 ports.
        """
        logger.info("📥 Météo des 3 ports du Titanic...")

        all_dfs = []
        for city_name, coords in TITANIC_PORTS.items():
            df = self.fetch_weather_for_city(
                city_name=city_name,
                latitude=coords["latitude"],
                longitude=coords["longitude"],
                start_date=start_date,
                end_date=end_date,
            )
            df["port_code"] = coords["code"]
            df["country"] = coords["country"]
            all_dfs.append(df)

        combined = pd.concat(all_dfs, ignore_index=True)
        logger.info(f"✅ {len(combined)} lignes de météo pour 3 ports")
        return combined

    def _transform_to_dataframe(
        self,
        json_data: Dict[str, Any],
        city_name: str,
    ) -> pd.DataFrame:
        """
        Convertir les données JSON Open-Meteo en DataFrame.

        Args:
            json_data: Réponse JSON brute de l'API.
            city_name: Nom de la ville à ajouter.

        Returns:
            DataFrame nettoyé.
        """
        daily = json_data.get("daily", {})

        if not daily or "time" not in daily:
            logger.warning(f"  Pas de données daily pour {city_name}")
            return pd.DataFrame()

        df = pd.DataFrame(daily)
        df.rename(columns={"time": "date"}, inplace=True)
        df["date"] = pd.to_datetime(df["date"])
        df["city"] = city_name
        df["latitude"] = json_data.get("latitude")
        df["longitude"] = json_data.get("longitude")
        df["elevation"] = json_data.get("elevation")

        logger.info(f"  {city_name} : {len(df)} jours de données")
        return df

    def load_to_duckdb(
        self,
        df: pd.DataFrame,
        table: str = "raw.weather",
    ) -> int:
        """
        Charger le DataFrame météo dans DuckDB.

        Args:
            df: DataFrame à charger.
            table: Nom complet de la table (schema.table).

        Returns:
            Nombre de lignes insérées.
        """
        logger.info(f"💾 Chargement de {len(df)} lignes dans {table}...")

        try:
            conn = duckdb.connect(DB_PATH)
            schema = table.split(".")[0]
            conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")

            conn.register("df_weather", df)
            conn.execute(f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM df_weather")

            count = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            conn.close()

            logger.info(f"✅ {count} lignes dans {table}")
            return count

        except duckdb.IOException as e:
            if "Conflicting lock" in str(e):
                logger.error("❌ Base DuckDB verrouillée ! Ferme DBeaver.")
            raise


# ─── Fonction utilitaire ─────────────────────────────────────

def fetch_and_load_weather(
    start_date: str = "2026-02-03",
    end_date: str = "2026-02-10",
    table: str = "raw.weather",
) -> int:
    """
    Raccourci : fetch ports du Titanic + load.

    Args:
        start_date: Date début.
        end_date: Date fin.
        table: Table de destination.

    Returns:
        Nombre de lignes chargées.
    """
    api = OpenMeteoAPI()
    df = api.fetch_titanic_ports_weather(start_date, end_date)
    return api.load_to_duckdb(df, table=table)
