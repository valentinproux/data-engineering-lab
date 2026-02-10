"""
Client REST Countries API
============================
Récupère les données sur les pays depuis https://restcountries.com
et les charge dans DuckDB (raw.countries).

Usage :
    from pipelines.api_ingestion.rest_countries import RestCountriesAPI

    api = RestCountriesAPI()
    df = api.fetch_all_countries()
    api.load_to_duckdb(df)

    # Ou un pays spécifique
    df = api.fetch_country_by_code("FR")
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
BASE_URL = "https://restcountries.com"


class RestCountriesAPI:
    """
    Client pour l'API REST Countries v3.1.

    Endpoints utilisés :
        - /v3.1/all          : Tous les pays
        - /v3.1/alpha/{code} : Un pays par code ISO

    Attributes:
        client: Instance de GenericAPIClient.
        _cache: Cache en mémoire des résultats (optionnel).
    """

    def __init__(self, use_cache: bool = True) -> None:
        """
        Initialiser le client REST Countries.

        Args:
            use_cache: Si True, cache les résultats en mémoire.
        """
        self.client = GenericAPIClient(
            base_url=BASE_URL,
            timeout=30,
            max_retries=3,
            backoff_factor=1.0,
            rate_limit_delay=0.2,
        )
        self.use_cache = use_cache
        self._cache: Dict[str, Any] = {}
        logger.info("RestCountriesAPI initialisée")

    def fetch_all_countries(self) -> pd.DataFrame:
        """
        Récupérer les données de tous les pays.

        Filtre les champs pour ne garder que les colonnes utiles.

        Returns:
            DataFrame avec les données de ~250 pays.
        """
        logger.info("📥 Récupération de tous les pays...")

        # Vérifier le cache
        if self.use_cache and "all_countries" in self._cache:
            logger.info("  (résultat depuis le cache)")
            return self._cache["all_countries"]

        # Appel API avec max 10 champs (limite de l'API /all)
        fields = "name,capital,population,region,subregion,area,cca2,cca3,currencies,languages"
        data = self.client.fetch_json("/v3.1/all", params={"fields": fields})

        df = self._transform_to_dataframe(data)

        # Cache
        if self.use_cache:
            self._cache["all_countries"] = df

        logger.info(f"✅ {len(df)} pays récupérés")
        return df

    def fetch_country_by_code(self, code: str) -> pd.DataFrame:
        """
        Récupérer les données d'un pays par son code ISO.

        Args:
            code: Code ISO alpha-2 (ex: "FR") ou alpha-3 (ex: "FRA").

        Returns:
            DataFrame avec une ligne.
        """
        logger.info(f"📥 Récupération du pays {code}...")

        # Vérifier le cache
        cache_key = f"country_{code.upper()}"
        if self.use_cache and cache_key in self._cache:
            logger.info("  (résultat depuis le cache)")
            return self._cache[cache_key]

        data = self.client.fetch_json(f"/v3.1/alpha/{code}")
        df = self._transform_to_dataframe(data)

        if self.use_cache:
            self._cache[cache_key] = df

        logger.info(f"✅ Pays {code} récupéré")
        return df

    def _transform_to_dataframe(self, json_data: List[Dict]) -> pd.DataFrame:
        """
        Convertir les données JSON brutes en DataFrame propre.

        Extrait les champs imbriqués (nom, capitale, monnaie, langues)
        et aplatit la structure.

        Args:
            json_data: Liste de dictionnaires JSON (un par pays).

        Returns:
            DataFrame nettoyé.
        """
        records = []

        for country in json_data:
            # Extraire le nom (structure imbriquée)
            name_obj = country.get("name", {})
            common_name = name_obj.get("common", "") if isinstance(name_obj, dict) else str(name_obj)
            official_name = name_obj.get("official", "") if isinstance(name_obj, dict) else ""

            # Capitale (liste → première valeur)
            capitals = country.get("capital", [])
            capital = capitals[0] if capitals else None

            # Coordonnées (optionnel, pas toujours dans la réponse)
            latlng = country.get("latlng", [])
            latitude = latlng[0] if len(latlng) > 0 else None
            longitude = latlng[1] if len(latlng) > 1 else None

            # Monnaies (dict → première clé)
            currencies = country.get("currencies", {})
            if currencies and isinstance(currencies, dict):
                first_currency_code = list(currencies.keys())[0]
                first_currency_name = currencies[first_currency_code].get("name", "")
            else:
                first_currency_code = None
                first_currency_name = None

            # Langues (dict → valeurs séparées par virgule)
            languages = country.get("languages", {})
            languages_str = ", ".join(languages.values()) if isinstance(languages, dict) else None

            records.append({
                "country_name": common_name,
                "official_name": official_name,
                "alpha2_code": country.get("cca2"),
                "alpha3_code": country.get("cca3"),
                "capital": capital,
                "region": country.get("region"),
                "subregion": country.get("subregion"),
                "population": country.get("population"),
                "area_km2": country.get("area"),
                "latitude": latitude,
                "longitude": longitude,
                "currency_code": first_currency_code,
                "currency_name": first_currency_name,
                "languages": languages_str,
            })

        df = pd.DataFrame(records)
        logger.info(f"  DataFrame : {len(df)} lignes, {len(df.columns)} colonnes")
        return df

    def load_to_duckdb(
        self,
        df: pd.DataFrame,
        table: str = "raw.countries",
    ) -> int:
        """
        Charger le DataFrame dans DuckDB.

        Args:
            df: DataFrame à charger.
            table: Nom complet de la table (schema.table).

        Returns:
            Nombre de lignes insérées.

        Raises:
            duckdb.IOException: Si la base est verrouillée.
        """
        logger.info(f"💾 Chargement de {len(df)} lignes dans {table}...")

        try:
            conn = duckdb.connect(DB_PATH)
            schema = table.split(".")[0]
            conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")

            conn.register("df_countries", df)
            conn.execute(f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM df_countries")

            count = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            conn.close()

            logger.info(f"✅ {count} lignes dans {table}")
            return count

        except duckdb.IOException as e:
            if "Conflicting lock" in str(e):
                logger.error("❌ Base DuckDB verrouillée ! Ferme DBeaver.")
            raise


# ─── Fonction utilitaire ─────────────────────────────────────

def fetch_and_load_countries(table: str = "raw.countries") -> int:
    """
    Raccourci : fetch + load en un appel.

    Args:
        table: Table de destination.

    Returns:
        Nombre de lignes chargées.
    """
    api = RestCountriesAPI()
    df = api.fetch_all_countries()
    return api.load_to_duckdb(df, table=table)
