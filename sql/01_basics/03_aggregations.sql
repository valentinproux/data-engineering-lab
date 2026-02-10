-- ============================================================================
-- 03 - AGGREGATIONS : Résumer les données avec GROUP BY
-- ============================================================================
-- Dataset : raw.titanic (891 passagers du Titanic)
-- ============================================================================

-- ---------------------------------------------------------------------------
-- 1. Fonctions d'agrégation de base
-- ---------------------------------------------------------------------------
SELECT 
    COUNT(*)            AS total_passagers,
    SUM(Survived)       AS total_survivants,
    AVG(Age)            AS age_moyen,
    MIN(Age)            AS age_min,
    MAX(Age)            AS age_max,
    AVG(Fare)           AS prix_moyen,
    SUM(Fare)           AS revenu_total
FROM raw.titanic;

-- ---------------------------------------------------------------------------
-- 2. GROUP BY - Regrouper par une colonne
-- ---------------------------------------------------------------------------
-- Statistiques par classe
SELECT 
    Pclass,
    COUNT(*) AS nb_passagers,
    SUM(Survived) AS nb_survivants,
    ROUND(AVG(Survived) * 100, 1) AS taux_survie_pct,
    ROUND(AVG(Age), 1) AS age_moyen,
    ROUND(AVG(Fare), 2) AS prix_moyen
FROM raw.titanic
GROUP BY Pclass
ORDER BY Pclass;

-- Statistiques par sexe
SELECT 
    Sex,
    COUNT(*) AS nb_passagers,
    SUM(Survived) AS nb_survivants,
    ROUND(AVG(Survived) * 100, 1) AS taux_survie_pct
FROM raw.titanic
GROUP BY Sex;

-- ---------------------------------------------------------------------------
-- 3. GROUP BY sur plusieurs colonnes
-- ---------------------------------------------------------------------------
-- Taux de survie par classe ET sexe
SELECT 
    Pclass,
    Sex,
    COUNT(*) AS nb_passagers,
    SUM(Survived) AS nb_survivants,
    ROUND(AVG(Survived) * 100, 1) AS taux_survie_pct
FROM raw.titanic
GROUP BY Pclass, Sex
ORDER BY Pclass, Sex;

-- Par port d'embarquement et classe
SELECT 
    Embarked,
    Pclass,
    COUNT(*) AS nb_passagers,
    ROUND(AVG(Fare), 2) AS prix_moyen
FROM raw.titanic
WHERE Embarked IS NOT NULL
GROUP BY Embarked, Pclass
ORDER BY Embarked, Pclass;

-- ---------------------------------------------------------------------------
-- 4. HAVING - Filtrer les groupes
-- ---------------------------------------------------------------------------
-- Note : WHERE filtre les lignes AVANT l'agrégation
--        HAVING filtre les groupes APRÈS l'agrégation

-- Groupes d'âge ayant plus de 50 passagers
SELECT 
    CASE 
        WHEN Age < 12 THEN 'Enfant'
        WHEN Age < 18 THEN 'Adolescent'
        WHEN Age < 60 THEN 'Adulte'
        ELSE 'Senior'
    END AS tranche_age,
    COUNT(*) AS nb_passagers,
    ROUND(AVG(Survived) * 100, 1) AS taux_survie_pct
FROM raw.titanic
WHERE Age IS NOT NULL
GROUP BY tranche_age
HAVING COUNT(*) > 50
ORDER BY taux_survie_pct DESC;

-- ---------------------------------------------------------------------------
-- 5. Agrégations avec CASE WHEN
-- ---------------------------------------------------------------------------
SELECT 
    Pclass,
    COUNT(*) AS total,
    SUM(CASE WHEN Sex = 'female' THEN 1 ELSE 0 END) AS nb_femmes,
    SUM(CASE WHEN Sex = 'male' THEN 1 ELSE 0 END) AS nb_hommes,
    SUM(CASE WHEN Age < 18 THEN 1 ELSE 0 END) AS nb_mineurs,
    SUM(CASE WHEN Survived = 1 AND Sex = 'female' THEN 1 ELSE 0 END) AS femmes_survivantes,
    SUM(CASE WHEN Survived = 1 AND Sex = 'male' THEN 1 ELSE 0 END) AS hommes_survivants
FROM raw.titanic
GROUP BY Pclass
ORDER BY Pclass;

-- ---------------------------------------------------------------------------
-- 6. Agrégations statistiques avancées (DuckDB)
-- ---------------------------------------------------------------------------
SELECT 
    Pclass,
    COUNT(*) AS n,
    ROUND(AVG(Age), 2) AS age_moyen,
    ROUND(STDDEV(Age), 2) AS age_ecart_type,
    ROUND(MEDIAN(Age), 1) AS age_median,
    ROUND(QUANTILE_CONT(Age, 0.25), 1) AS age_q1,
    ROUND(QUANTILE_CONT(Age, 0.75), 1) AS age_q3
FROM raw.titanic
WHERE Age IS NOT NULL
GROUP BY Pclass
ORDER BY Pclass;

-- ---------------------------------------------------------------------------
-- EXERCICES
-- ---------------------------------------------------------------------------

-- EX1 : Calculer le taux de survie par port d'embarquement

-- EX2 : Trouver la classe où le prix moyen du billet est le plus élevé

-- EX3 : Pour chaque combinaison (Pclass, Embarked), calculer :
--        - le nombre de passagers
--        - le taux de survie
--        - le prix moyen
--        Ne garder que les groupes avec au moins 20 passagers

-- EX4 : Créer un résumé avec le nombre de passagers voyageant :
--        - Seuls (SibSp=0 AND Parch=0)
--        - En couple (SibSp=1 AND Parch=0)  
--        - En famille (Parch > 0)
--        Et calculer le taux de survie de chaque groupe
