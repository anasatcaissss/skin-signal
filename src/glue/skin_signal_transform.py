"""
Skin Signal - AWS Glue ETL job (PySpark): clean, standardize and integrate both sources.

Input (S3 raw zone):
  raw/sephora/products/product_info.csv     Sephora products (Kaggle)
  raw/sephora/reviews/*.csv                 Sephora skincare reviews (Kaggle)
  raw/obf/ingest_date=.../brand=....jsonl   Open Beauty Facts products (API, from Lambda)

Output (S3 curated zone, Parquet):
  curated/products/             one row per Sephora skincare product + OBF match result
  curated/product_ingredients/  one row per product x standardized ingredient
  curated/reviews/              cleaned reviews (no personal data)
  curated/run_summary/          one row appended per job run (data quality numbers for KPIs)

Steps:  1 clean  ->  2 standardize ingredient names  ->  3 match products  ->  4 write
The ingredient scores themselves are calculated with SQL in Athena (src/athena/).
"""

import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

# ---------- start Spark (on AWS Glue, or locally for testing) ----------
try:
    from awsglue.context import GlueContext
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"])
    BASE = f"s3://{args['BUCKET']}"
    spark = GlueContext(SparkContext.getOrCreate()).spark_session
except ImportError:                                  # local test: python script.py <folder>
    BASE = sys.argv[1]
    spark = SparkSession.builder.master("local[2]").appName("skin-signal").getOrCreate()

MATCH_THRESHOLD = 0.8         # share of shared name words needed to accept a Sephora <-> OBF match
RUN_TS = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

# Small synonym list: different names for the same ingredient -> one standard name
SYNONYMS = {
    "aqua": "water", "eau": "water", "water-aqua-eau": "water", "aqua-water": "water",
    "water-aqua": "water", "aqua-water-eau": "water", "water-eau": "water",
    "vitamin-b3": "niacinamide", "vitamin-e": "tocopherol", "vitamin-a": "retinol",
    "vitamin-c": "ascorbic-acid", "l-ascorbic-acid": "ascorbic-acid",
    "parfum": "fragrance", "fragrance-parfum": "fragrance", "parfum-fragrance": "fragrance",
}
synonym_map = F.create_map(*[F.lit(x) for kv in SYNONYMS.items() for x in kv])

ACCENTS_FROM = "áàâäãåéèêëíìîïóòôöõúùûüñçø"
ACCENTS_TO = "aaaaaaeeeeiiiiooooouuuunco"


def slug(col):
    """Same format as OBF tags: 'La Roche-Posay' -> 'la-roche-posay'."""
    c = F.translate(F.lower(col), ACCENTS_FROM, ACCENTS_TO)
    c = F.regexp_replace(c, "[^a-z0-9]+", "-")
    return F.regexp_replace(c, "^-+|-+$", "")


def name_norm(col):
    """Product name for comparison: lower case, letters and digits only."""
    c = F.translate(F.lower(col), ACCENTS_FROM, ACCENTS_TO)
    return F.trim(F.regexp_replace(c, "[^a-z0-9]+", " "))


def standard_ingredient(col):
    """Ingredient slug + synonym replacement -> one standard name."""
    s = slug(col)
    return F.coalesce(synonym_map[s], s)


# =====================================================================
# 1. CLEAN
# =====================================================================
# 1a. Sephora products: skincare only, one row per product_id
products_raw = (spark.read.option("header", True).option("multiLine", True)
                .option("escape", '"').csv(f"{BASE}/raw/sephora/products/"))
products = (products_raw
            .filter(F.col("primary_category") == "Skincare")
            .filter(F.col("product_id").isNotNull())
            .dropDuplicates(["product_id"])
            .select("product_id", "product_name", "brand_name", "secondary_category",
                    F.col("price_usd").cast("double").alias("price_usd"), "ingredients")
            .withColumn("brand_slug", slug(F.col("brand_name")))
            .withColumn("name_norm", name_norm(F.col("product_name"))))

# 1b. Sephora reviews: valid rating, known product, no duplicates, no personal data
reviews_raw = (spark.read.option("header", True).option("multiLine", True)
               .option("escape", '"').csv(f"{BASE}/raw/sephora/reviews/"))
reviews_total = reviews_raw.count()
reviews = (reviews_raw
           .withColumn("rating", F.col("rating").cast("int"))
           .filter(F.col("rating").between(1, 5))
           .filter(F.col("product_id").isNotNull())
           .dropDuplicates(["author_id", "product_id", "submission_time"])
           .join(products.select("product_id"), "product_id", "inner")   # skincare products only
           .select("product_id", "rating",
                   F.col("is_recommended").cast("double").cast("int").alias("is_recommended"),
                   F.coalesce(F.lower(F.col("skin_type")), F.lit("unknown")).alias("skin_type"),
                   F.to_date(F.col("submission_time")).alias("review_date")))
# author_id and review text are dropped here -> no personal data in the curated zone
reviews_clean = reviews.count()

# 1c. Open Beauty Facts: newest version of each product, only products with ingredients
obf_raw = spark.read.json(f"{BASE}/raw/obf/")      # ingest_date + brand become columns
latest = Window.partitionBy("code").orderBy(F.col("ingest_date").desc())
obf = (obf_raw
       .filter(F.col("code").isNotNull() & F.col("product_name").isNotNull())
       .filter(F.size("ingredients_tags") > 0)
       .withColumn("rn", F.row_number().over(latest)).filter("rn = 1").drop("rn")
       .withColumn("name_norm", name_norm(F.col("product_name"))))
obf_products = obf.count()
latest_obf_ingest = obf_raw.agg(F.max(F.col("ingest_date").cast("string"))).first()[0]

# =====================================================================
# 2. MATCH Sephora products with OBF products (same brand + similar name)
#    Names differ between the sources, e.g.
#      Sephora: "Moisturizing Cream"   OBF: "CeraVe Moisturizing Cream 454 g"
#    so before comparing we remove the brand words and sizes (ml, g, oz)
#    and compare the remaining WORDS:
#      similarity = shared words / words of the shorter name   (overlap coefficient)
#    A match needs similarity >= 0.8 AND at least 2 shared words.
# =====================================================================
SIZE_PATTERN = r"\b\d+([.,]\d+)?\s*(ml|g|gr|oz|fl|mg|l|kg|pcs|x)\b"


def name_tokens(name_col, brand_col):
    clean = F.regexp_replace(name_col, SIZE_PATTERN, " ")
    words = F.array_remove(F.split(F.trim(F.regexp_replace(clean, " +", " ")), " "), "")
    return F.array_distinct(F.array_except(words, F.split(brand_col, "-")))


sephora_names = (products.select("product_id", "brand_slug", "name_norm")
                 .withColumn("tok_s", name_tokens(F.col("name_norm"), F.col("brand_slug"))))
obf_by_brand = (obf.select("code", F.col("name_norm").alias("obf_name"),
                           F.explode("brands_tags").alias("brand_slug"))
                .withColumn("tok_o", name_tokens(F.col("obf_name"), F.col("brand_slug"))))

candidates = (sephora_names.join(obf_by_brand, "brand_slug")
              .filter((F.size("tok_s") > 0) & (F.size("tok_o") > 0))
              .withColumn("shared", F.size(F.array_intersect("tok_s", "tok_o")))
              .withColumn("similarity",
                          F.col("shared") / F.least(F.size("tok_s"), F.size("tok_o")))
              .withColumn("jaccard", F.col("shared") / F.size(F.array_union("tok_s", "tok_o"))))
best = Window.partitionBy("product_id").orderBy(F.col("similarity").desc(), F.col("jaccard").desc())
matches = (candidates.withColumn("rn", F.row_number().over(best)).filter("rn = 1")
           .filter((F.col("similarity") >= MATCH_THRESHOLD) & (F.col("shared") >= 2))
           .select("product_id", F.col("code").alias("obf_code"),
                   F.round("similarity", 3).alias("match_similarity")))

# =====================================================================
# 3. STANDARDIZE ingredients
#    matched products -> OBF ingredient tags (already standardized by OBF)
#    other products   -> Sephora ingredient text, split and cleaned by us
# =====================================================================
obf_ingredients = (obf.select(F.col("code").alias("obf_code"),
                              F.explode("ingredients_tags").alias("tag"))
                   .withColumn("ingredient",
                               standard_ingredient(F.regexp_replace("tag", "^[a-z]{2}:", "")))
                   .select("obf_code", "ingredient"))

from_obf = (matches.join(obf_ingredients, "obf_code")
            .select("product_id", "ingredient", F.lit("open_beauty_facts").alias("ingredient_source")))

sephora_tokens = (products.join(matches, "product_id", "left_anti")
                  .withColumn("txt", F.regexp_replace("ingredients", r"[\[\]'\"]", ""))
                  .withColumn("token", F.explode(F.split("txt", ",")))
                  .withColumn("token", F.regexp_replace(F.lower("token"), r"\(.*?\)", ""))
                  .withColumn("token", F.regexp_extract("token", r"([^:]*)$", 1))   # 'Ingredients: x' -> 'x'
                  .withColumn("ingredient", standard_ingredient(F.col("token"))))
from_sephora = (sephora_tokens
                .filter(F.length("ingredient").between(2, 60))
                .select("product_id", "ingredient", F.lit("sephora_text").alias("ingredient_source")))

product_ingredients = from_obf.unionByName(from_sephora).dropDuplicates(["product_id", "ingredient"])

# =====================================================================
# 4. WRITE curated tables (Parquet) + run summary for the KPIs
# =====================================================================
n_ingr = product_ingredients.groupBy("product_id").agg(
    F.count("*").alias("n_ingredients"), F.first("ingredient_source").alias("ingredient_source"))
products_out = (products.drop("ingredients", "name_norm")
                .join(matches, "product_id", "left")
                .join(n_ingr, "product_id", "left")
                .withColumn("matched", F.col("obf_code").isNotNull()))

products_out.write.mode("overwrite").parquet(f"{BASE}/curated/products/")
product_ingredients.write.mode("overwrite").parquet(f"{BASE}/curated/product_ingredients/")
# all OBF ingredients (one row per OBF product x ingredient) -> "market prevalence" of each ingredient
(obf_ingredients.join(obf.select(F.col("code").alias("obf_code"),
                                F.col("brands_tags")[0].alias("brand_slug")), "obf_code")
 .dropDuplicates(["obf_code", "ingredient"])
 .write.mode("overwrite").parquet(f"{BASE}/curated/obf_ingredients/"))
reviews.write.mode("overwrite").parquet(f"{BASE}/curated/reviews/")

n_products = products_out.count()
n_matched = products_out.filter("matched").count()
n_with_ingredients = products_out.filter(F.col("n_ingredients") > 0).count()
summary = spark.createDataFrame([(
    RUN_TS, n_products, n_matched, round(n_matched / max(n_products, 1), 4),
    n_with_ingredients, round(n_with_ingredients / max(n_products, 1), 4),
    reviews_total, reviews_clean, reviews_total - reviews_clean,
    round((reviews_total - reviews_clean) / max(reviews_total, 1), 4),
    obf_products, latest_obf_ingest,
)], "run_ts string, n_products long, n_matched long, match_rate double, "
    "n_with_ingredients long, ingredient_coverage double, reviews_total long, "
    "reviews_clean long, reviews_rejected long, reject_rate double, "
    "obf_products long, latest_obf_ingest string")
summary.write.mode("append").parquet(f"{BASE}/curated/run_summary/")
summary.show(truncate=False)
print("Skin Signal transform finished")
