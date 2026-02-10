"""
API Ingestion - Data Engineering Lab
========================================
Clients pour ingérer des données depuis des APIs publiques.

Modules :
    - generic_api      : Client HTTP générique avec retry et rate limiting
    - rest_countries   : Client REST Countries API (données pays)
    - open_meteo       : Client Open-Meteo API (données météo)

Usage :
    from pipelines.api_ingestion.rest_countries import RestCountriesAPI
    from pipelines.api_ingestion.open_meteo import OpenMeteoAPI
"""
