-- ============================================================================
-- 01 - WINDOW FUNCTIONS : Calculs sur des fenêtres de données
-- ============================================================================
-- Les fonctions de fenêtrage permettent de faire des calculs sur un ensemble
-- de lignes liées à la ligne courante, SANS réduire le nombre de lignes.
-- ============================================================================

-- ---------------------------------------------------------------------------
-- 1. ROW_NUMBER() - Numéroter les lignes
-- ---------------------------------------------------------------------------
-- Rang des passagers par prix de billet décroissant, par classe
SELECT 
    Name,
    Pclass,
    Fare,
    ROW_NUMBER() OVER (PARTITION BY Pclass ORDER BY Fare DESC) AS rang_dans_classe
FROM raw.titanic
QUALIFY rang_dans_classe <= 5;

-- ---------------------------------------------------------------------------
-- 2. RANK() vs DENSE_RANK()
-- ---------------------------------------------------------------------------
-- RANK : peut sauter des rangs (1, 2, 2, 4)
-- DENSE_RANK : ne saute pas (1, 2, 2, 3)
SELECT 
    Name,
    Age,
    Pclass,
    RANK() OVER (ORDER BY Age DESC) AS rank_age,
    DENSE_RANK() OVER (ORDER BY Age DESC) AS dense_rank_age
FROM raw.titanic
WHERE Age IS NOT NULL
LIMIT 20;

-- ---------------------------------------------------------------------------
-- 3. Agrégations en fenêtre : calculer sans réduire
-- ---------------------------------------------------------------------------
-- Comparer chaque passager à la moyenne de sa classe
SELECT 
    Name,
    Pclass,
    Fare,
    ROUND(AVG(Fare) OVER (PARTITION BY Pclass), 2) AS fare_moy_classe,
    ROUND(Fare - AVG(Fare) OVER (PARTITION BY Pclass), 2) AS ecart_vs_moyenne,
    ROUND(Fare / AVG(Fare) OVER (PARTITION BY Pclass) * 100, 1) AS pct_de_la_moyenne
FROM raw.titanic
ORDER BY Pclass, Fare DESC
LIMIT 20;

-- ---------------------------------------------------------------------------
-- 4. SUM() OVER - Totaux cumulés
-- ---------------------------------------------------------------------------
-- Total cumulé des tarifs par ordre d'embarquement (PassengerId)
SELECT 
    PassengerId,
    Name,
    Fare,
    SUM(Fare) OVER (ORDER BY PassengerId) AS cumul_fare,
    ROUND(SUM(Fare) OVER (ORDER BY PassengerId) / 
          SUM(Fare) OVER () * 100, 2) AS pct_cumule
FROM raw.titanic
LIMIT 20;

-- Cumul par classe
SELECT 
    PassengerId,
    Name,
    Pclass,
    Fare,
    SUM(Fare) OVER (PARTITION BY Pclass ORDER BY Fare DESC) AS cumul_dans_classe
FROM raw.titanic
QUALIFY ROW_NUMBER() OVER (PARTITION BY Pclass ORDER BY Fare DESC) <= 10;

-- ---------------------------------------------------------------------------
-- 5. LAG() et LEAD() - Accéder aux lignes précédentes/suivantes
-- ---------------------------------------------------------------------------
-- Comparer le tarif de chaque passager avec le précédent (trié par tarif)
SELECT 
    Name,
    Pclass,
    Fare,
    LAG(Fare) OVER (PARTITION BY Pclass ORDER BY Fare) AS fare_precedent,
    LEAD(Fare) OVER (PARTITION BY Pclass ORDER BY Fare) AS fare_suivant,
    ROUND(Fare - LAG(Fare) OVER (PARTITION BY Pclass ORDER BY Fare), 2) AS diff_avec_precedent
FROM raw.titanic
WHERE Pclass = 1
ORDER BY Fare
LIMIT 20;

-- ---------------------------------------------------------------------------
-- 6. FIRST_VALUE / LAST_VALUE / NTH_VALUE
-- ---------------------------------------------------------------------------
SELECT DISTINCT
    Pclass,
    FIRST_VALUE(Name) OVER (PARTITION BY Pclass ORDER BY Fare DESC) AS passager_plus_cher,
    FIRST_VALUE(Fare) OVER (PARTITION BY Pclass ORDER BY Fare DESC) AS fare_max,
    FIRST_VALUE(Name) OVER (PARTITION BY Pclass ORDER BY Fare ASC) AS passager_moins_cher,
    FIRST_VALUE(Fare) OVER (PARTITION BY Pclass ORDER BY Fare ASC) AS fare_min
FROM raw.titanic
ORDER BY Pclass;

-- ---------------------------------------------------------------------------
-- 7. NTILE() - Diviser en groupes égaux (quartiles, déciles)
-- ---------------------------------------------------------------------------
SELECT 
    Name,
    Age,
    Fare,
    NTILE(4) OVER (ORDER BY Fare) AS quartile_fare,
    NTILE(10) OVER (ORDER BY Fare) AS decile_fare
FROM raw.titanic
WHERE Age IS NOT NULL
LIMIT 20;

-- Taux de survie par quartile de tarif
SELECT 
    quartile_fare,
    COUNT(*) AS nb_passagers,
    ROUND(AVG(Survived) * 100, 1) AS taux_survie_pct,
    ROUND(MIN(Fare), 2) AS fare_min,
    ROUND(MAX(Fare), 2) AS fare_max
FROM (
    SELECT *, NTILE(4) OVER (ORDER BY Fare) AS quartile_fare
    FROM raw.titanic
)
GROUP BY quartile_fare
ORDER BY quartile_fare;

-- ---------------------------------------------------------------------------
-- EXERCICES
-- ---------------------------------------------------------------------------

-- EX1 : Pour chaque passager, afficher son rang d'âge au sein de son sexe
--        (le plus vieux = rang 1)

-- EX2 : Calculer pour chaque passager l'écart entre son tarif et 
--        le tarif médian de sa classe

-- EX3 : Créer des déciles d'âge et calculer le taux de survie par décile

-- EX4 : Pour chaque classe, afficher les 3 passagers les plus jeunes 
--        et les 3 plus âgés
