-- ============================================================================
-- 04 - JOINS : Joindre des tables
-- ============================================================================
-- Ce fichier crée d'abord des tables de référence, puis montre les jointures.
-- ============================================================================

-- ---------------------------------------------------------------------------
-- Préparation : Créer des tables de référence pour les exercices
-- ---------------------------------------------------------------------------

-- Table de référence des classes
CREATE OR REPLACE TABLE raw.classes AS
SELECT * FROM (VALUES
    (1, '1ère Classe', 'Pont supérieur', 'Luxe'),
    (2, '2ème Classe', 'Pont milieu', 'Confort'),
    (3, '3ème Classe', 'Pont inférieur', 'Économique')
) AS t(class_id, class_name, deck_location, category);

-- Table de référence des ports
CREATE OR REPLACE TABLE raw.ports AS
SELECT * FROM (VALUES
    ('S', 'Southampton', 'Angleterre', 51.9),
    ('C', 'Cherbourg', 'France', 49.6),
    ('Q', 'Queenstown', 'Irlande', 51.8)
) AS t(port_code, port_name, country, latitude);

-- Table des tarifs moyens historiques par classe
CREATE OR REPLACE TABLE raw.fare_reference AS
SELECT * FROM (VALUES
    (1, 80.0, 120.0, 'Cabine privée avec salon'),
    (2, 20.0, 40.0, 'Cabine partagée'),
    (3, 7.0, 15.0, 'Dortoir commun')
) AS t(pclass, fare_low, fare_high, accommodation_type);

-- ---------------------------------------------------------------------------
-- 1. INNER JOIN - Ne garde que les correspondances
-- ---------------------------------------------------------------------------
SELECT 
    t.Name,
    t.Pclass,
    c.class_name,
    c.deck_location,
    t.Fare
FROM raw.titanic t
INNER JOIN raw.classes c ON t.Pclass = c.class_id
LIMIT 15;

-- ---------------------------------------------------------------------------
-- 2. LEFT JOIN - Garde toutes les lignes de gauche
-- ---------------------------------------------------------------------------
SELECT 
    t.Name,
    t.Embarked,
    p.port_name,
    p.country
FROM raw.titanic t
LEFT JOIN raw.ports p ON t.Embarked = p.port_code
LIMIT 15;

-- Vérifier les passagers sans port correspondant
SELECT 
    t.Name,
    t.Embarked,
    p.port_name
FROM raw.titanic t
LEFT JOIN raw.ports p ON t.Embarked = p.port_code
WHERE p.port_name IS NULL;

-- ---------------------------------------------------------------------------
-- 3. Jointures multiples
-- ---------------------------------------------------------------------------
SELECT 
    t.Name,
    t.Age,
    c.class_name,
    c.category,
    p.port_name,
    p.country,
    t.Fare,
    t.Survived
FROM raw.titanic t
INNER JOIN raw.classes c ON t.Pclass = c.class_id
LEFT JOIN raw.ports p ON t.Embarked = p.port_code
ORDER BY t.Fare DESC
LIMIT 20;

-- ---------------------------------------------------------------------------
-- 4. Jointures avec agrégations
-- ---------------------------------------------------------------------------
-- Statistiques par nom de classe (pas juste le numéro)
SELECT 
    c.class_name,
    c.category,
    COUNT(*) AS nb_passagers,
    ROUND(AVG(t.Survived) * 100, 1) AS taux_survie_pct,
    ROUND(AVG(t.Fare), 2) AS prix_moyen
FROM raw.titanic t
INNER JOIN raw.classes c ON t.Pclass = c.class_id
GROUP BY c.class_name, c.category
ORDER BY c.class_name;

-- Statistiques par port avec nom complet
SELECT 
    p.port_name,
    p.country,
    COUNT(*) AS nb_passagers,
    ROUND(AVG(t.Survived) * 100, 1) AS taux_survie_pct,
    ROUND(AVG(t.Fare), 2) AS prix_moyen
FROM raw.titanic t
INNER JOIN raw.ports p ON t.Embarked = p.port_code
GROUP BY p.port_name, p.country
ORDER BY nb_passagers DESC;

-- ---------------------------------------------------------------------------
-- 5. CROSS JOIN - Produit cartésien (toutes les combinaisons)
-- ---------------------------------------------------------------------------
-- Toutes les combinaisons classe x port
SELECT 
    c.class_name,
    p.port_name,
    COUNT(t.PassengerId) AS nb_passagers
FROM raw.classes c
CROSS JOIN raw.ports p
LEFT JOIN raw.titanic t ON t.Pclass = c.class_id AND t.Embarked = p.port_code
GROUP BY c.class_name, p.port_name
ORDER BY c.class_name, p.port_name;

-- ---------------------------------------------------------------------------
-- 6. Self JOIN - Joindre une table avec elle-même
-- ---------------------------------------------------------------------------
-- Trouver les passagers qui ont le même numéro de ticket (même groupe/famille)
SELECT 
    a.Name AS passager_1,
    b.Name AS passager_2,
    a.Ticket,
    a.Pclass
FROM raw.titanic a
INNER JOIN raw.titanic b 
    ON a.Ticket = b.Ticket 
    AND a.PassengerId < b.PassengerId
ORDER BY a.Ticket
LIMIT 20;

-- ---------------------------------------------------------------------------
-- 7. Jointure avec condition complexe : comparer le tarif au tarif de référence
-- ---------------------------------------------------------------------------
SELECT 
    t.Name,
    t.Pclass,
    t.Fare,
    f.fare_low,
    f.fare_high,
    f.accommodation_type,
    CASE 
        WHEN t.Fare < f.fare_low THEN 'Sous le tarif'
        WHEN t.Fare > f.fare_high THEN 'Au-dessus du tarif'
        ELSE 'Tarif normal'
    END AS comparaison_tarif
FROM raw.titanic t
INNER JOIN raw.fare_reference f ON t.Pclass = f.pclass
ORDER BY t.Fare DESC
LIMIT 20;

-- ---------------------------------------------------------------------------
-- EXERCICES
-- ---------------------------------------------------------------------------

-- EX1 : Afficher pour chaque passager : son nom, le nom de sa classe,
--        le nom de son port d'embarquement, et s'il a survécu

-- EX2 : Quel pays d'embarquement a le meilleur taux de survie ?

-- EX3 : Pour chaque type d'hébergement (accommodation_type), 
--        calculer le nombre de survivants et de non-survivants

-- EX4 : Trouver les groupes de passagers (même Ticket) de plus de 3 personnes
--        et calculer le taux de survie de chaque groupe
