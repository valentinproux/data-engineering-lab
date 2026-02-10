{{
    config(
        materialized='table'
    )
}}

/*
    Modèle analytics : Titanic enrichi avec données pays

    Jointure entre stg_titanic et stg_countries pour ajouter
    les informations contextuelles sur le port d'embarquement.

    Enrichissements :
    - Nom du pays d'embarquement, capitale, population, région
    - Monnaie du pays
    - Coordonnées du port
    - Densité de population
*/

with titanic as (
    select * from {{ ref('stg_titanic') }}
),

countries as (
    select * from {{ ref('stg_countries') }}
),

-- Mapping explicite port Titanic → infos
port_mapping as (
    select
        'S' as embarkation_port,
        'Southampton' as port_city,
        'GB' as country_code
    union all
    select 'C', 'Cherbourg', 'FR'
    union all
    select 'Q', 'Queenstown', 'IE'
),

enriched as (
    select
        -- ── Données Titanic (toutes les colonnes) ──
        t.passenger_id,
        t.full_name,
        t.title,
        t.title_group,
        t.gender,
        t.age,
        t.age_was_imputed,
        t.ticket_class,
        t.fare_amount,
        t.embarkation_port,
        t.siblings_spouses,
        t.parents_children,
        t.family_size,
        t.ticket_number,
        t.cabin_number,
        t.has_cabin,
        t.cabin_deck,
        t.survived,

        -- ── Enrichissement port ──
        pm.port_city as embarkation_city,

        -- ── Enrichissement pays ──
        c.country_name as embarkation_country,
        c.official_name as embarkation_country_official,
        c.capital_city as country_capital,
        c.region as country_region,
        c.subregion as country_subregion,
        c.population as country_population,
        c.area_km2 as country_area_km2,
        c.population_density_km2 as country_density,
        c.currency_code as country_currency_code,
        c.currency_name as country_currency_name,
        c.languages as country_languages,

        -- ── Métadonnées ──
        current_timestamp as _enriched_at

    from titanic t
    left join port_mapping pm
        on t.embarkation_port = pm.embarkation_port
    left join countries c
        on pm.country_code = c.country_code_2
)

select * from enriched
