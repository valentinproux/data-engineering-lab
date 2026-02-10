-- ============================================================================
-- 02 - CTEs (Common Table Expressions) : Structurer ses requêtes
-- ============================================================================
-- Les CTEs permettent de décomposer des requêtes complexes en étapes 
-- lisibles et réutilisables. C'est LE pattern fondamental en Data Engineering.
-- ============================================================================

-- ---------------------------------------------------------------------------
-- 1. CTE basique - Nommer une sous-requête
-- ---------------------------------------------------------------------------
WITH survivants AS (
    SELECT *
    FROM raw.titanic
    WHERE Survived = 1
)
SELECT 
    Pclass,
    COUNT(*) AS nb_survivants,
    ROUND(AVG(Age), 1) AS age_moyen
FROM survivants
GROUP BY Pclass
ORDER BY Pclass;

-- ---------------------------------------------------------------------------
-- 2. CTEs multiples - Chaîner les étapes
-- ---------------------------------------------------------------------------
WITH 
-- Étape 1 : Nettoyer les données
passagers_propres AS (
    SELECT 
        PassengerId,
        Name,
        CASE WHEN Sex = 'male' THEN 'Homme' ELSE 'Femme' END AS sexe,
        COALESCE(Age, 29.7) AS age,  -- Remplacer NULL par la moyenne
        Pclass AS classe,
        Fare AS tarif,
        Survived AS a_survecu,
        SibSp + Parch AS taille_famille
    FROM raw.titanic
),

-- Étape 2 : Catégoriser
passagers_categorises AS (
    SELECT 
        *,
        CASE 
            WHEN age < 12 THEN 'Enfant'
            WHEN age < 18 THEN 'Adolescent'  
            WHEN age < 60 THEN 'Adulte'
            ELSE 'Senior'
        END AS tranche_age,
        CASE 
            WHEN taille_famille = 0 THEN 'Seul'
            WHEN taille_famille <= 3 THEN 'Petite famille'
            ELSE 'Grande famille'
        END AS type_famille
    FROM passagers_propres
)

-- Étape 3 : Analyser
SELECT 
    tranche_age,
    type_famille,
    COUNT(*) AS nb_passagers,
    SUM(a_survecu) AS nb_survivants,
    ROUND(AVG(a_survecu) * 100, 1) AS taux_survie_pct
FROM passagers_categorises
GROUP BY tranche_age, type_famille
ORDER BY taux_survie_pct DESC;

-- ---------------------------------------------------------------------------
-- 3. CTE avec fenêtrage
-- ---------------------------------------------------------------------------
WITH ranked_passengers AS (
    SELECT 
        Name,
        Pclass,
        Fare,
        ROW_NUMBER() OVER (PARTITION BY Pclass ORDER BY Fare DESC) AS rang
    FROM raw.titanic
)
SELECT *
FROM ranked_passengers
WHERE rang <= 3
ORDER BY Pclass, rang;

-- ---------------------------------------------------------------------------
-- 4. Pattern Data Engineering : Source → Staging → Analytics
-- ---------------------------------------------------------------------------
-- Ce pattern est exactement ce que fait dbt !

WITH 
-- SOURCE : Données brutes
source AS (
    SELECT * FROM raw.titanic
),

-- STAGING : Nettoyage et standardisation
staging AS (
    SELECT 
        PassengerId AS passenger_id,
        TRIM(Name) AS full_name,
        -- Extraire le titre (Mr, Mrs, Miss, etc.)
        REGEXP_EXTRACT(Name, ', ([A-Za-z]+)\.', 1) AS title,
        CASE Sex 
            WHEN 'male' THEN 'M'
            WHEN 'female' THEN 'F'
        END AS gender,
        COALESCE(Age, MEDIAN(Age) OVER ()) AS age,
        Pclass AS ticket_class,
        Fare AS fare_amount,
        COALESCE(Embarked, 'S') AS embarkation_port,
        SibSp AS siblings_spouses,
        Parch AS parents_children,
        SibSp + Parch AS family_size,
        Survived AS survived,
        Cabin AS cabin_number
    FROM source
),

-- ANALYTICS : Métriques business
analytics AS (
    SELECT 
        *,
        CASE 
            WHEN age < 12 THEN 'Child'
            WHEN age < 18 THEN 'Teenager'
            WHEN age < 60 THEN 'Adult'
            ELSE 'Senior'
        END AS age_group,
        CASE 
            WHEN family_size = 0 THEN 'Solo'
            WHEN family_size <= 3 THEN 'Small Family'
            ELSE 'Large Family'
        END AS travel_group,
        NTILE(4) OVER (ORDER BY fare_amount) AS fare_quartile
    FROM staging
)

SELECT 
    ticket_class,
    age_group,
    travel_group,
    COUNT(*) AS passengers,
    ROUND(AVG(survived) * 100, 1) AS survival_rate,
    ROUND(AVG(fare_amount), 2) AS avg_fare
FROM analytics
GROUP BY ticket_class, age_group, travel_group
HAVING COUNT(*) >= 5
ORDER BY survival_rate DESC;

-- ---------------------------------------------------------------------------
-- 5. CTE récursive (bonus DuckDB)
-- ---------------------------------------------------------------------------
-- Générer une série de nombres pour créer des tranches d'âge
WITH RECURSIVE age_ranges AS (
    SELECT 0 AS age_start, 10 AS age_end
    UNION ALL
    SELECT age_end, age_end + 10
    FROM age_ranges
    WHERE age_end < 80
)
SELECT 
    ar.age_start || '-' || ar.age_end AS tranche,
    COUNT(t.PassengerId) AS nb_passagers,
    ROUND(AVG(t.Survived) * 100, 1) AS taux_survie_pct
FROM age_ranges ar
LEFT JOIN raw.titanic t ON t.Age >= ar.age_start AND t.Age < ar.age_end
GROUP BY ar.age_start, ar.age_end
ORDER BY ar.age_start;

-- ---------------------------------------------------------------------------
-- EXERCICES
-- ---------------------------------------------------------------------------

-- EX1 : Écrire une CTE en 3 étapes :
--        1) Filtrer les passagers avec un âge connu
--        2) Ajouter une colonne "is_child" (Age < 12)
--        3) Calculer le taux de survie des enfants vs adultes par classe

-- EX2 : Utiliser une CTE pour trouver le passager le plus cher 
--        de chaque port d'embarquement

-- EX3 : Créer un pipeline CTE complet qui produit un rapport :
--        Pour chaque titre (Mr, Mrs, Miss, Master, etc.) :
--        - Nombre de passagers
--        - Âge moyen
--        - Taux de survie
--        - Tarif moyen
