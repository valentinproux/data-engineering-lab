{{
    config(
        materialized='view'
    )
}}

/*
    Modèle staging : Nettoyage des données météo (Open-Meteo API)

    Source : raw.weather (chargé depuis l'API Open-Meteo)
    
    Transformations :
    - Renommage des colonnes en snake_case lisible
    - Calcul de l'amplitude thermique
    - Classification des conditions météo (weathercode)
    - Arrondi des valeurs numériques
*/

with source as (
    select * from {{ source('raw', 'weather') }}
),

cleaned as (
    select
        -- Localisation
        city as port_city,
        port_code as embarkation_code,
        country,
        latitude,
        longitude,
        elevation,

        -- Date
        cast(date as date) as weather_date,

        -- Températures (°C)
        round(temperature_2m_max, 1) as temp_max_celsius,
        round(temperature_2m_min, 1) as temp_min_celsius,
        round((temperature_2m_max + temperature_2m_min) / 2.0, 1) as temp_mean_celsius,
        round(temperature_2m_max - temperature_2m_min, 1) as temp_range_celsius,

        -- Précipitations (mm)
        round(coalesce(precipitation_sum, 0), 1) as precipitation_mm,
        round(coalesce(rain_sum, 0), 1) as rain_mm,
        coalesce(precipitation_sum, 0) > 0 as had_precipitation,

        -- Vent (km/h)
        round(coalesce(wind_speed_10m_max, 0), 1) as wind_max_kmh,
        round(coalesce(wind_gusts_10m_max, 0), 1) as wind_gusts_max_kmh,

        -- Code météo → description lisible
        weather_code as weathercode,
        case
            when weathercode in (0)         then 'Clear sky'
            when weathercode in (1, 2, 3)   then 'Partly cloudy'
            when weathercode in (45, 48)    then 'Fog'
            when weathercode in (51, 53, 55) then 'Drizzle'
            when weathercode in (61, 63, 65) then 'Rain'
            when weathercode in (71, 73, 75) then 'Snow'
            when weathercode in (80, 81, 82) then 'Rain showers'
            when weathercode in (95, 96, 99) then 'Thunderstorm'
            else 'Unknown'
        end as weather_description,

        -- Métadonnées
        current_timestamp as _loaded_at

    from source
    where date is not null
)

select * from cleaned
