"""
NAO Client - Wrapper Python pour l'agent analytics
====================================================
Permet d'interagir avec les données via DuckDB + Ollama
sans passer par l'interface web NAO.

Usage :
    from nao.client import NAOClient

    client = NAOClient()
    result = client.query("Quel est le taux de survie par classe ?")
    print(result.sql)
    print(result.dataframe)
"""

from nao.client.nao_client import NAOClient, NAOResponse

__all__ = ["NAOClient", "NAOResponse"]
