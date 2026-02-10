{{
    config(
        materialized='view'
    )
}}

/*
    Modèle staging : Nettoyage des données pays (REST Countries API)

    Source : raw.countries (chargé depuis l'API REST Countries)
    
    Transformations :
    - Sélection des colonnes utiles
    - Renommage en snake_case (déjà fait à l'ingestion)
    - Gestion des NULLs
    - Calcul de la densité de population
    - Ajout du mapping port Titanic → pays
*/

with source as (
    select * from {{ source('raw', 'countries') }}
),

cleaned as (
    select
        -- Identifiants
        coalesce(alpha2_code, 'XX') as country_code_2,
        coalesce(alpha3_code, 'XXX') as country_code_3,

        -- Noms
        coalesce(country_name, 'Unknown') as country_name,
        coalesce(official_name, country_name) as official_name,
        coalesce(capital, 'N/A') as capital_city,

        -- Géographie
        coalesce(region, 'Unknown') as region,
        coalesce(subregion, 'Unknown') as subregion,
        latitude,
        longitude,
        area_km2,

        -- Démographie
        coalesce(population, 0) as population,
        case
            when area_km2 > 0 and population > 0
            then round(population / area_km2, 2)
            else null
        end as population_density_km2,

        -- Économie & Culture
        currency_code,
        currency_name,
        languages,

        -- Mapping Titanic : quel port d'embarquement correspond à ce pays
        case
            when alpha2_code = 'GB' then 'S'   -- Southampton
            when alpha2_code = 'FR' then 'C'   -- Cherbourg
            when alpha2_code = 'IE' then 'Q'   -- Queenstown
            else null
        end as titanic_embarkation_code,

        -- Métadonnées
        current_timestamp as _loaded_at

    from source
    where alpha2_code is not null
)

select * from cleaned
