-- =====================================================================
-- Skin Signal - Amazon Athena SQL
-- Run the statements ONE AT A TIME (select one statement, then Run).
-- Bucket: skin-signal-anastasiia
-- =====================================================================


-- ---------------------------------------------------------------------
-- 1. Database
-- ---------------------------------------------------------------------
CREATE DATABASE IF NOT EXISTS skin_signal;


-- ---------------------------------------------------------------------
-- 2. Tables on the curated zone (Parquet files written by the Glue job)
-- ---------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS skin_signal.products (
  product_id         string,
  product_name       string,
  brand_name         string,
  secondary_category string,
  price_usd          double,
  brand_slug         string,
  obf_code           string,
  match_similarity   double,
  n_ingredients      bigint,
  ingredient_source  string,
  matched            boolean
)
STORED AS PARQUET
LOCATION 's3://skin-signal-anastasiia/curated/products/';

CREATE EXTERNAL TABLE IF NOT EXISTS skin_signal.product_ingredients (
  product_id        string,
  ingredient        string,
  ingredient_source string
)
STORED AS PARQUET
LOCATION 's3://skin-signal-anastasiia/curated/product_ingredients/';

CREATE EXTERNAL TABLE IF NOT EXISTS skin_signal.reviews (
  product_id     string,
  rating         int,
  is_recommended int,
  skin_type      string,
  review_date    date
)
STORED AS PARQUET
LOCATION 's3://skin-signal-anastasiia/curated/reviews/';

-- one row per Glue job run (data quality numbers)
CREATE EXTERNAL TABLE IF NOT EXISTS skin_signal.run_summary (
  run_ts              string,
  n_products          bigint,
  n_matched           bigint,
  match_rate          double,
  n_with_ingredients  bigint,
  ingredient_coverage double,
  reviews_total       bigint,
  reviews_clean       bigint,
  reviews_rejected    bigint,
  reject_rate         double,
  obf_products        bigint,
  latest_obf_ingest   string
)
STORED AS PARQUET
LOCATION 's3://skin-signal-anastasiia/curated/run_summary/';

-- one row per Lambda run (run logs written by the ingestion Lambda)
CREATE EXTERNAL TABLE IF NOT EXISTS skin_signal.ingest_runs (
  run_id               string,
  started_at           string,
  finished_at          string,
  ingest_date          string,
  status               string,
  `trigger`            string,
  cycle                int,
  next_index           int,
  total_brands         int,
  api_calls            int,
  brands_processed     int,
  brands_with_products int,
  products_saved       int,
  errors               int
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://skin-signal-anastasiia/raw/obf_runs/';


-- ---------------------------------------------------------------------
-- 3. Ingredient scores (the integration of both sources)
--    lift = avg rating of products with the ingredient (for one skin type)
--         - avg rating of all products (for the same skin type)
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW skin_signal.ingredient_scores AS
WITH baseline AS (
  SELECT skin_type, AVG(rating) AS avg_rating_all
  FROM skin_signal.reviews
  GROUP BY skin_type
),
per_ingredient AS (
  SELECT r.skin_type,
         pi.ingredient,
         COUNT(DISTINCT r.product_id)      AS n_products,
         COUNT(*)                          AS n_reviews,
         AVG(r.rating)                     AS avg_rating,
         AVG(r.is_recommended)             AS recommend_rate
  FROM skin_signal.reviews r
  JOIN skin_signal.product_ingredients pi ON r.product_id = pi.product_id
  GROUP BY r.skin_type, pi.ingredient
)
SELECT p.skin_type,
       p.ingredient,
       p.n_products,
       p.n_reviews,
       ROUND(p.avg_rating, 3)                    AS avg_rating,
       ROUND(p.recommend_rate, 3)                AS recommend_rate,
       ROUND(p.avg_rating - b.avg_rating_all, 3) AS lift
FROM per_ingredient p
JOIN baseline b ON p.skin_type = b.skin_type
WHERE p.n_products >= 20      -- small samples cannot top the list
  AND p.n_reviews  >= 500;


-- ---------------------------------------------------------------------
-- 4. Business question:
--    Which ingredients are rated best by customers with DRY skin?
-- ---------------------------------------------------------------------
SELECT ingredient, n_products, n_reviews, avg_rating, recommend_rate, lift
FROM skin_signal.ingredient_scores
WHERE skin_type = 'dry'
ORDER BY lift DESC
LIMIT 15;

-- Same question, only for moisturizers
WITH moist AS (
  SELECT product_id FROM skin_signal.products WHERE secondary_category = 'Moisturizers'
),
base AS (
  SELECT AVG(rating) AS avg_all FROM skin_signal.reviews
  WHERE skin_type = 'dry' AND product_id IN (SELECT product_id FROM moist)
)
SELECT pi.ingredient,
       COUNT(DISTINCT r.product_id)                       AS n_products,
       COUNT(*)                                           AS n_reviews,
       ROUND(AVG(r.rating), 3)                            AS avg_rating,
       ROUND(AVG(r.rating) - (SELECT avg_all FROM base), 3) AS lift
FROM skin_signal.reviews r
JOIN skin_signal.product_ingredients pi ON r.product_id = pi.product_id
WHERE r.skin_type = 'dry' AND r.product_id IN (SELECT product_id FROM moist)
GROUP BY pi.ingredient
HAVING COUNT(DISTINCT r.product_id) >= 10 AND COUNT(*) >= 200
ORDER BY lift DESC
LIMIT 15;


-- ---------------------------------------------------------------------
-- 5. KPI queries
-- ---------------------------------------------------------------------

-- KPI 1 - Freshness: how old is the newest API data? (target: <= 7 days)
SELECT MAX(ingest_date)                                              AS latest_ingest,
       date_diff('day', date(MAX(ingest_date)), current_date)        AS data_age_days
FROM skin_signal.ingest_runs
WHERE status IN ('SUCCEEDED', 'PARTIAL');

-- KPI 2 - Coverage: share of products with standardized ingredients (latest run)
SELECT run_ts, n_products, n_matched, match_rate, n_with_ingredients, ingredient_coverage
FROM skin_signal.run_summary
ORDER BY run_ts DESC
LIMIT 1;

-- KPI 3 - Correctness / validity: share of rejected reviews (target: <= 1 %)
SELECT run_ts, reviews_total, reviews_clean, reviews_rejected, reject_rate
FROM skin_signal.run_summary
ORDER BY run_ts DESC
LIMIT 1;

-- KPI 4 - Reliability: share of successful scheduled runs (target: >= 95 %)
SELECT COUNT(*)                                                         AS runs,
       SUM(CASE WHEN status = 'SUCCEEDED' THEN 1 ELSE 0 END)            AS succeeded,
       ROUND(AVG(CASE WHEN status = 'SUCCEEDED' THEN 1.0 ELSE 0 END), 3) AS success_rate,
       SUM(api_calls)                                                   AS total_api_calls,
       SUM(products_saved)                                              AS total_products_saved
FROM skin_signal.ingest_runs;


-- ---------------------------------------------------------------------
-- 6. Proof that the pipeline runs repeatedly (run history)
-- ---------------------------------------------------------------------
SELECT run_id, started_at, finished_at, "trigger", status, cycle,
       brands_processed, brands_with_products, products_saved, api_calls, errors
FROM skin_signal.ingest_runs
ORDER BY started_at;

SELECT run_ts, n_products, match_rate, ingredient_coverage, obf_products, latest_obf_ingest
FROM skin_signal.run_summary
ORDER BY run_ts;


-- ---------------------------------------------------------------------
-- 7. Ingredient-level integration with Open Beauty Facts
--    (works for ALL products, not only the few matched ones)
-- ---------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS skin_signal.obf_ingredients (
  obf_code   string,
  ingredient string,
  brand_slug string
)
STORED AS PARQUET
LOCATION 's3://skin-signal-anastasiia/curated/obf_ingredients/';

-- How common is each ingredient in the open product database (market prevalence)?
CREATE OR REPLACE VIEW skin_signal.obf_prevalence AS
SELECT ingredient,
       COUNT(DISTINCT obf_code) AS obf_products,
       ROUND(1.0 * COUNT(DISTINCT obf_code)
             / (SELECT COUNT(DISTINCT obf_code) FROM skin_signal.obf_ingredients), 3) AS obf_share
FROM skin_signal.obf_ingredients
GROUP BY ingredient;

-- Business answer: ingredients customers with dry skin love (Sephora lift)
-- + how common they already are on the market (Open Beauty Facts).
-- High lift + low market share = opportunity to stand out.
SELECT s.ingredient, s.n_products, s.n_reviews, s.avg_rating, s.lift,
       COALESCE(p.obf_products, 0) AS obf_products,
       COALESCE(p.obf_share, 0)    AS obf_share
FROM skin_signal.ingredient_scores s
LEFT JOIN skin_signal.obf_prevalence p ON s.ingredient = p.ingredient
WHERE s.skin_type = 'dry'
ORDER BY s.lift DESC
LIMIT 15;

-- KPI 5 - Vocabulary coverage: share of Sephora ingredient names that are
-- also known in the Open Beauty Facts ingredient vocabulary
SELECT COUNT(*)                                                       AS sephora_ingredient_rows,
       SUM(CASE WHEN p.ingredient IS NOT NULL THEN 1 ELSE 0 END)      AS recognized_by_obf,
       ROUND(AVG(CASE WHEN p.ingredient IS NOT NULL THEN 1.0 ELSE 0 END), 3) AS vocabulary_coverage
FROM skin_signal.product_ingredients pi
LEFT JOIN skin_signal.obf_prevalence p ON pi.ingredient = p.ingredient;
