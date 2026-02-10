{{
    config(
        materialized='table'
    )
}}

/*
    Analyse de survie par classe de billet.
    
    Métriques : taux de survie, âge moyen, tarif moyen, taille famille.
*/

with passengers as (
    select * from {{ ref('stg_titanic') }}
)

select 
    ticket_class,
    count(*) as total_passengers,
    sum(case when survived then 1 else 0 end) as survivors,
    sum(case when not survived then 1 else 0 end) as non_survivors,
    round(avg(case when survived then 1.0 else 0.0 end) * 100, 1) as survival_rate_pct,
    round(avg(age), 1) as avg_age,
    round(avg(fare_amount), 2) as avg_fare,
    round(avg(family_size), 1) as avg_family_size
from passengers
group by ticket_class
order by ticket_class
