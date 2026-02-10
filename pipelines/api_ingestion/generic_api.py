"""
Client API générique avec retry et rate limiting
====================================================
Classe de base pour tous les clients API du projet.
Fournit : requêtes HTTP, retry avec backoff exponentiel,
rate limiting, parsing JSON, logging.

Usage :
    from pipelines.api_ingestion.generic_api import GenericAPIClient

    client = GenericAPIClient(base_url="https://api.example.com")
    data = client.make_request("/endpoint", params={"key": "value"})
"""

import time
import logging
from typing import Any, Dict, List, Optional, Union

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)


class GenericAPIClient:
    """
    Client HTTP générique avec retry, rate limiting et logging.

    Attributes:
        base_url: URL de base de l'API.
        timeout: Timeout par requête en secondes.
        max_retries: Nombre maximum de tentatives.
        backoff_factor: Facteur de backoff exponentiel.
        rate_limit_delay: Délai entre requêtes (secondes).
    """

    def __init__(
        self,
        base_url: str,
        timeout: int = 30,
        max_retries: int = 3,
        backoff_factor: float = 1.0,
        rate_limit_delay: float = 0.5,
        headers: Optional[Dict[str, str]] = None,
    ) -> None:
        """
        Initialiser le client API.

        Args:
            base_url: URL de base (ex: "https://api.example.com").
            timeout: Timeout par requête en secondes.
            max_retries: Nombre de retries automatiques.
            backoff_factor: Facteur backoff (1.0 → 1s, 2s, 4s...).
            rate_limit_delay: Pause entre requêtes successives.
            headers: Headers HTTP supplémentaires.
        """
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self.rate_limit_delay = rate_limit_delay
        self._last_request_time: float = 0.0

        # Session avec retry automatique
        self.session = requests.Session()
        retry_strategy = Retry(
            total=max_retries,
            backoff_factor=backoff_factor,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"],
        )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)

        # Headers par défaut
        default_headers = {
            "Accept": "application/json",
            "User-Agent": "DataEngineeringLab/1.0",
        }
        if headers:
            default_headers.update(headers)
        self.session.headers.update(default_headers)

        logger.info(f"Client API initialisé : {self.base_url}")

    def _apply_rate_limit(self) -> None:
        """Respecter le rate limit entre les requêtes."""
        if self.rate_limit_delay > 0 and self._last_request_time > 0:
            elapsed = time.time() - self._last_request_time
            if elapsed < self.rate_limit_delay:
                wait = self.rate_limit_delay - elapsed
                logger.debug(f"Rate limit : pause de {wait:.2f}s")
                time.sleep(wait)

    def make_request(
        self,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> requests.Response:
        """
        Effectuer une requête GET avec retry et rate limiting.

        Args:
            endpoint: Chemin de l'endpoint (ex: "/v3.1/all").
            params: Paramètres de query string.
            headers: Headers supplémentaires pour cette requête.

        Returns:
            Objet Response de requests.

        Raises:
            requests.exceptions.RequestException: En cas d'erreur réseau.
            requests.exceptions.HTTPError: En cas de code HTTP >= 400.
        """
        url = f"{self.base_url}{endpoint}"
        self._apply_rate_limit()

        logger.info(f"GET {url}")
        if params:
            logger.debug(f"  Params: {params}")

        try:
            response = self.session.get(
                url,
                params=params,
                headers=headers,
                timeout=self.timeout,
            )
            self._last_request_time = time.time()

            # Log le résultat
            logger.info(f"  → {response.status_code} ({len(response.content)} bytes)")

            # Lever une exception si erreur HTTP
            response.raise_for_status()
            return response

        except requests.exceptions.Timeout:
            logger.error(f"  → Timeout après {self.timeout}s pour {url}")
            raise
        except requests.exceptions.ConnectionError:
            logger.error(f"  → Erreur de connexion pour {url}")
            raise
        except requests.exceptions.HTTPError as e:
            logger.error(f"  → Erreur HTTP {response.status_code} : {e}")
            raise
        except requests.exceptions.RequestException as e:
            logger.error(f"  → Erreur requête : {e}")
            raise

    def parse_response(
        self, response: requests.Response
    ) -> Union[Dict[str, Any], List[Any]]:
        """
        Parser la réponse JSON d'une requête.

        Args:
            response: Objet Response de requests.

        Returns:
            Données JSON parsées (dict ou list).

        Raises:
            ValueError: Si le JSON est invalide.
        """
        try:
            data = response.json()
            if isinstance(data, list):
                logger.info(f"  Parsé : {len(data)} éléments")
            elif isinstance(data, dict):
                logger.info(f"  Parsé : {len(data)} clés")
            return data
        except ValueError as e:
            logger.error(f"  → Erreur parsing JSON : {e}")
            raise

    def fetch_json(
        self,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> Union[Dict[str, Any], List[Any]]:
        """
        Raccourci : requête + parsing en un seul appel.

        Args:
            endpoint: Chemin de l'endpoint.
            params: Paramètres de query string.

        Returns:
            Données JSON parsées.
        """
        response = self.make_request(endpoint, params=params)
        return self.parse_response(response)
