{{
    config(
        materialized='view'
    )
}}

/*
    Modèle staging : Nettoyage et standardisation des données Titanic
    
    Transformations :
    - Renommage en snake_case
    - Extraction du titre du nom
    - Imputation de l'âge par médiane du titre
    - Standardisation des codes
    - Calcul taille famille
*/

with source as (
    select * from {{ source('raw', 'titanic') }}
),

-- Calculer la médiane d'âge par titre pour l'imputation
title_age_medians as (
    select 
        regexp_extract("Name", ', ([A-Za-z]+)\.', 1) as title,
        median("Age") as median_age
    from source
    where "Age" is not null
    group by 1
),

-- Transformation principale
cleaned as (
    select 
        s."PassengerId" as passenger_id,
        trim(s."Name") as full_name,
        
        -- Extraction et regroupement du titre
        regexp_extract(s."Name", ', ([A-Za-z]+)\.', 1) as title,
        case 
            when regexp_extract(s."Name", ', ([A-Za-z]+)\.', 1) in ('Mr', 'Mrs', 'Miss', 'Master') 
                then regexp_extract(s."Name", ', ([A-Za-z]+)\.', 1)
            when regexp_extract(s."Name", ', ([A-Za-z]+)\.', 1) in ('Mme', 'Ms', 'Lady', 'Countess') 
                then 'Mrs'
            when regexp_extract(s."Name", ', ([A-Za-z]+)\.', 1) = 'Mlle' 
                then 'Miss'
            else 'Other'
        end as title_group,
        
        -- Genre standardisé
        case s."Sex" when 'male' then 'M' else 'F' end as gender,
        
        -- Âge avec imputation
        coalesce(s."Age", tam.median_age) as age,
        s."Age" is null as age_was_imputed,
        
        -- Classe et tarif
        s."Pclass" as ticket_class,
        round(s."Fare", 2) as fare_amount,
        
        -- Port d'embarquement (S par défaut pour les NULL)
        coalesce(s."Embarked", 'S') as embarkation_port,
        
        -- Famille
        s."SibSp" as siblings_spouses,
        s."Parch" as parents_children,
        s."SibSp" + s."Parch" as family_size,
        
        -- Cabine
        s."Ticket" as ticket_number,
        s."Cabin" as cabin_number,
        s."Cabin" is not null as has_cabin,
        case 
            when s."Cabin" is not null then left(s."Cabin", 1)
            else 'Unknown'
        end as cabin_deck,
        
        -- Survie
        cast(s."Survived" as boolean) as survived,
        
        -- Métadonnées
        current_timestamp as _loaded_at

    from source s
    left join title_age_medians tam 
        on regexp_extract(s."Name", ', ([A-Za-z]+)\.', 1) = tam.title
)

select * from cleaned
