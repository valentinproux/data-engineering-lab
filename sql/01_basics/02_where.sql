-- ============================================================================
-- 02 - WHERE : Filtrer les données
-- ============================================================================
-- Dataset : raw.titanic (891 passagers du Titanic)
-- ============================================================================

-- ---------------------------------------------------------------------------
-- 1. Filtres simples avec comparaisons
-- ---------------------------------------------------------------------------
-- Passagers de 1ère classe
SELECT Name, Pclass, Fare
FROM raw.titanic
WHERE Pclass = 1
LIMIT 10;

-- Passagers de plus de 50 ans
SELECT Name, Age, Survived
FROM raw.titanic
WHERE Age > 50
ORDER BY Age DESC;

-- Billets coûtant plus de 100
SELECT Name, Fare, Pclass
FROM raw.titanic
WHERE Fare > 100
ORDER BY Fare DESC;

-- ---------------------------------------------------------------------------
-- 2. Opérateurs logiques : AND, OR, NOT
-- ---------------------------------------------------------------------------
-- Femmes de 1ère classe
SELECT Name, Sex, Pclass, Survived
FROM raw.titanic
WHERE Sex = 'female' AND Pclass = 1;

-- Enfants (< 12 ans) OU personnes âgées (> 65 ans)
SELECT Name, Age, Survived
FROM raw.titanic
WHERE Age < 12 OR Age > 65
ORDER BY Age;

-- Passagers qui n'ont PAS embarqué à Southampton
SELECT Name, Embarked
FROM raw.titanic
WHERE NOT Embarked = 'S'
  AND Embarked IS NOT NULL;

-- ---------------------------------------------------------------------------
-- 3. IN - Tester l'appartenance à une liste
-- ---------------------------------------------------------------------------
SELECT Name, Pclass, Embarked
FROM raw.titanic
WHERE Embarked IN ('C', 'Q')
ORDER BY Embarked;

-- ---------------------------------------------------------------------------
-- 4. BETWEEN - Intervalle de valeurs
-- ---------------------------------------------------------------------------
-- Passagers entre 20 et 30 ans
SELECT Name, Age, Fare
FROM raw.titanic
WHERE Age BETWEEN 20 AND 30
ORDER BY Age;

-- Billets entre 50 et 100
SELECT Name, Fare, Pclass
FROM raw.titanic
WHERE Fare BETWEEN 50 AND 100
ORDER BY Fare DESC;

-- ---------------------------------------------------------------------------
-- 5. LIKE - Recherche de motifs dans le texte
-- ---------------------------------------------------------------------------
-- Noms commençant par "Mrs."
SELECT Name, Age, Survived
FROM raw.titanic
WHERE Name LIKE 'Mrs.%';

-- Noms contenant "William"
SELECT Name
FROM raw.titanic
WHERE Name LIKE '%William%';

-- ---------------------------------------------------------------------------
-- 6. IS NULL / IS NOT NULL - Gérer les valeurs manquantes
-- ---------------------------------------------------------------------------
-- Passagers dont l'âge est inconnu
SELECT Name, Age, Cabin
FROM raw.titanic
WHERE Age IS NULL;

-- Passagers avec une cabine renseignée
SELECT Name, Cabin, Pclass
FROM raw.titanic
WHERE Cabin IS NOT NULL
ORDER BY Pclass;

-- Compter les valeurs manquantes
SELECT 
    COUNT(*) AS total,
    COUNT(Age) AS avec_age,
    COUNT(*) - COUNT(Age) AS sans_age,
    COUNT(Cabin) AS avec_cabin,
    COUNT(*) - COUNT(Cabin) AS sans_cabin
FROM raw.titanic;

-- ---------------------------------------------------------------------------
-- 7. Combinaisons complexes
-- ---------------------------------------------------------------------------
-- Femmes survivantes de 1ère ou 2ème classe, entre 20 et 40 ans
SELECT Name, Age, Pclass, Survived
FROM raw.titanic
WHERE Sex = 'female'
  AND Survived = 1
  AND Pclass IN (1, 2)
  AND Age BETWEEN 20 AND 40
ORDER BY Pclass, Age;

-- ---------------------------------------------------------------------------
-- EXERCICES
-- ---------------------------------------------------------------------------

-- EX1 : Trouver tous les hommes de moins de 18 ans qui ont survécu

-- EX2 : Lister les passagers embarqués à Cherbourg ('C') avec un billet > 50

-- EX3 : Trouver les passagers dont le nom contient "Master" (jeunes garçons)
--        et afficher leur nom, âge et statut de survie

-- EX4 : Compter combien de passagers ont à la fois un âge ET une cabine renseignés

-- EX5 : Trouver les passagers de 3ème classe qui ont payé plus de 20
--        et qui voyageaient seuls (SibSp = 0 AND Parch = 0)
