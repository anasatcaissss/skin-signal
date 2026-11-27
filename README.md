# Skin Signal

**From customer reviews and ingredient lists to evidence-based skincare product development.**

Large-scale Data Architectures – final project · Corvinus University of Budapest · Anastasiia Zolotareva

Skin Signal is a serverless AWS data pipeline. It combines **1.1 million Sephora customer reviews** with **ingredient data from the Open Beauty Facts API**. The output shows a product team which ingredients customers with a given skin type rate best, and how common those ingredients already are on the market.

---

## Contents
1. [Business problem](#1-business-problem)
2. [Stakeholders and value](#2-stakeholders-and-value)
3. [Data sources](#3-data-sources)
4. [Architecture](#4-architecture)
5. [Costs](#5-costs)
6. [KPIs](#6-kpis)
7. [Implementation](#7-implementation)
8. [Results and interpretation](#8-results-and-interpretation)
9. [Proof that the pipeline runs repeatedly](#9-proof-that-the-pipeline-runs-repeatedly)
10. [Limitations and changes from the proposal](#10-limitations-and-changes-from-the-proposal)
11. [How to reproduce](#11-how-to-reproduce)
12. [GenAI and synthetic data](#12-genai-and-synthetic-data)
13. [References](#13-references)

---

## 1. Business problem

A skincare brand is planning its next moisturizer. Today its product team picks the key ingredients from trend reports and intuition. The real evidence is never compared: over a million customer reviews and thousands of ingredient lists are scattered, unstructured and written with inconsistent ingredient names.

| As-is | To-be |
|---|---|
| Analysts copy reviews into Excel by hand | All reviews and ingredients in one queryable S3 data lake |
| Ingredient lists are free text with inconsistent names (*Aqua / Water / Eau*) | Ingredient names standardized to one vocabulary |
| One comparison takes weeks and covers a few dozen products | Ingredient × skin-type scores with one SQL query in seconds |

**Business question:**
> Which active ingredients should our next moisturizer for **dry skin** feature, and which of them are still rare on the market?

## 2. Stakeholders and value

| Stakeholder | Role | Value from Skin Signal |
|---|---|---|
| Head of Product Development | Sponsor | Chooses formulas based on what customers rate highly, so fewer failed launches |
| Marketing team | User | Product claims per skin type backed by real customer evidence |
| Data analyst | User / contributor | Weeks of manual copying become a SQL query |
| Regulatory & compliance | Can block | Traceable data (raw zone kept unchanged), ODbL licence attribution, no personal data in curated tables |
| IT | Contributor | Serverless, low-maintenance platform with pay-per-use cost (about $1 per month) |

## 3. Data sources

| | Sephora Products & Skincare Reviews | Open Beauty Facts (OBF) API |
|---|---|---|
| Owner | Kaggle dataset (Sephora US, 2023) | Open Food Facts (non-profit, crowdsourced) |
| Format | CSV: 1 product file + 5 review files | JSON, REST API v2 (`/api/v2/search`) |
| Size | 8,494 products (2,420 skincare), 1,094,411 reviews (2008–2023) | 491 products saved for 143 Sephora skincare brands (235 unique with ingredients) |
| Ingestion | Uploaded once to S3 (static snapshot) | **Automated batch pull by Lambda on a schedule** |
| Content | Ratings, recommendation, skin type, price, raw ingredient text | Brands, product names, **standardized ingredient tags** |
| Personal data | Pseudonymous `author_id` → dropped in the curated zone | None |
| Licence | Kaggle dataset licence | ODbL, attribution required |

## 4. Architecture

```mermaid
flowchart LR
    A[Sephora CSV<br/>Kaggle] -->|manual upload once| R
    B[Open Beauty Facts API] -->|Lambda<br/>daily, EventBridge| R
    R[(S3 raw zone<br/>CSV + JSON Lines)] --> G[AWS Glue ETL<br/>PySpark, scheduled]
    G --> C[(S3 curated zone<br/>Parquet)]
    C --> D[Glue Data Catalog<br/>+ Amazon Athena SQL]
    D --> E[Ingredient scores<br/>+ KPI queries]
```

**S3 bucket `skin-signal-anastasiia`** (SSE-S3 encryption, Block Public Access on):

```
raw/sephora/products/product_info.csv        unchanged source files
raw/sephora/reviews/reviews_*.csv
raw/obf/ingest_date=YYYY-MM-DD/brand=<slug>.jsonl   API responses, one folder per day
raw/obf_runs/run_<id>.json                   run log of every Lambda run
config/brands.json, config/obf_state.json     brand list + where the last run stopped
curated/products/  curated/product_ingredients/  curated/reviews/
curated/obf_ingredients/  curated/run_summary/   Parquet tables written by Glue
athena-results/                               Athena query output
```

| Component | Service | What it does |
|---|---|---|
| Ingestion | **AWS Lambda** `skin-signal-obf-ingest` (Python 3.12) + **EventBridge** `rate(1 day)` | Calls the OBF API for every Sephora skincare brand and stores the answers unchanged |
| Storage | **Amazon S3** | Data lake: raw zone (unchanged), curated zone (clean Parquet) |
| Transformation | **AWS Glue 4.0** job `skin-signal-transform` (PySpark, G.1X, 2 workers), schedule `cron(0 13 * * ? *)` | Cleans, standardizes ingredient names, matches products, writes Parquet + run summary |
| Integration & serving | **Glue Data Catalog + Amazon Athena** (database `skin_signal`) | SQL tables and views, ingredient scores, KPI queries |
| Security | IAM `LabRole`, SSE-S3, Block Public Access | Least privilege within Learner Lab, encrypted storage, no public data |

**Why these choices support the business goal**
- **Batch, not streaming.** Product decisions follow cycles of months, so real-time data would add cost without value. In production the schedule is **weekly**; for the demo it runs **daily** to collect more proof runs.
- **Data lake with an unchanged raw zone.** Reviews and ingredient lists are messy. Keeping the originals makes every result reproducible and traceable, which compliance needs.
- **Serverless (Lambda, Glue, Athena).** No servers to maintain and pay-per-use pricing, so it costs about $1 per month.
- **Parquet + Athena.** Columnar files make queries scan only megabytes, so a business question is answered in about 3 seconds for fractions of a cent.

**Ingestion design (Lambda)**
- OBF allows max. 10 search requests per minute, so the function waits **7 s between calls** and sends a custom **User-Agent**.
- On HTTP 429 or 5xx it retries 3 times with back-off (30/60/90 s). One failing brand does not stop the run.
- Lambda runs at most 15 minutes, so a **state file** (`config/obf_state.json`) stores the next brand. The next run continues from there, and when the list is finished a new cycle starts.
- Every run writes a **manifest** (`raw/obf_runs/`) with status, trigger (`schedule` / `manual`), API calls and products saved. This is the basis of the reliability KPI and the proof of repeated runs.

## 5. Costs

Estimate made with the AWS Pricing Calculator (us-east-1) for a weekly production schedule:

| Service | Assumption | Monthly cost |
|---|---|---|
| Amazon S3 Standard | 3 GB stored; 2,000 PUT, 50,000 GET | $0.10 |
| AWS Lambda | 4 runs × 15 min × 512 MB (free tier) | $0.00 |
| AWS Glue ETL | 2 DPU × 40 min per month (4 runs) | $0.61 |
| Glue Data Catalog | < 1 million objects and requests (free) | $0.00 |
| Amazon Athena | 50 queries × 0.2 GB = 10 GB scanned | $0.05 |
| EventBridge Scheduler | 4 invocations per month | $0.00 |
| Amazon CloudWatch | 0.2 GB logs + 1 alarm | $0.20 |
| **Total** | | **$0.96 / month ≈ $11.52 / year** |

Estimate: <https://calculator.aws/#/estimate?id=df66cf6f7ce18ae599b85a2d32d70b659dc824cb>

**Business fit:** one month of the pipeline costs less than one hour of an analyst's time, and it replaces weeks of manual comparison. Glue is 64% of the cost, so the main cost lever is how often the Glue job runs. A weekly schedule is enough for the business.

## 6. KPIs

The KPIs follow standard **data quality dimensions** (timeliness, completeness, validity, consistency; DAMA UK 2013, ISO/IEC 25012) and a **service level objective** for reliability (Google SRE book). Every KPI is calculated **inside the pipeline**: Lambda writes run manifests, Glue writes a `run_summary` row every run, and Athena calculates the KPI (queries in [`src/athena/skin_signal_athena.sql`](src/athena/skin_signal_athena.sql), section 5 and 7).

| # | KPI | Dimension | How it is measured in the pipeline | Target | Result |
|---|---|---|---|---|---|
| 1 | **Freshness**: age of the newest API data | Timeliness | `date_diff(current_date, max(ingest_date))` over successful Lambda runs (`ingest_runs`) | ≤ 7 days | **0 days** ✅ |
| 2 | **Ingredient coverage**: share of skincare products with standardized ingredients | Completeness | Glue: products with ≥ 1 ingredient / all skincare products → `run_summary.ingredient_coverage` | ≥ 90 % | **94.4 %** (2,285 / 2,420) ✅ |
| 3 | **Review reject rate**: share of reviews removed by validation (invalid rating, duplicate, unknown product) | Validity | Glue: `(reviews_total − reviews_clean) / reviews_total` → `run_summary.reject_rate` | ≤ 1 % | **0.1 %** (1,040 rejected) ✅ |
| 4 | **Run success rate**: share of Lambda runs with status `SUCCEEDED` | Reliability (SLO) | Run manifests in `raw/obf_runs/` → `ingest_runs.status` | ≥ 95 % | **100 %** ✅ |
| 5 | **Vocabulary coverage**: share of Sephora ingredient rows whose standardized name also exists in the OBF vocabulary | Consistency | Athena join `product_ingredients` ⟕ `obf_prevalence` | ≥ 60 % | **70.7 %** (58,614 / 82,906) ✅ |
| – | *Monitoring metric:* product match rate (Sephora product ↔ OBF product) | Integration | `run_summary.match_rate` | – | 0.25 % (6 / 2,420), see [limitations](#10-limitations-and-changes-from-the-proposal) |

## 7. Implementation

| File | Service | Content |
|---|---|---|
| [`src/lambda/obf_ingest.py`](src/lambda/obf_ingest.py) | Lambda | API ingestion with rate limiting, retries, resumable state and run manifest |
| [`src/glue/skin_signal_transform.py`](src/glue/skin_signal_transform.py) | Glue (PySpark) | Cleaning, standardization, matching, curated Parquet tables, run summary |
| [`src/athena/skin_signal_athena.sql`](src/athena/skin_signal_athena.sql) | Athena | Tables, views, business queries, KPI queries, run history |

### 7.1 Cleaning (Glue)
- **Products:** only `primary_category = 'Skincare'`, non-null `product_id`, duplicates removed (2,420 products).
- **Reviews:** rating cast to integer and kept only if 1–5, duplicates on (author, product, time) removed, only reviews of skincare products kept. Missing `skin_type` → `'unknown'`. **`author_id` and review text are dropped**, so there is no personal data in the curated zone.
- **OBF:** only products with a code, a name and at least one ingredient tag. If a product was downloaded on several days, the **newest version** is kept (window function over `ingest_date`).

### 7.2 Ingredient standardization (Glue)
Ingredient names are turned into OBF-style slugs: lower case, accents removed, non-letters replaced by `-`. A synonym list then maps different names to one (`aqua`, `eau` → `water`; `vitamin-b3` → `niacinamide`; `parfum` → `fragrance` …).
- Sephora ingredient text is split on commas, with brackets and explanations in parentheses removed, and only names of 2–60 characters kept.
- OBF tags already have this format; only the language prefix (`en:`) is removed.

### 7.3 Integration
1. **Product level (Glue):** a Sephora product is matched to an OBF product of the **same brand** if their names share enough words. Brand words and sizes (`30 ml`, `1.7 oz`) are removed first. A match needs ≥ 80 % of the shorter name's words and at least 2 shared words. Matched products get the OBF ingredient list.
2. **Ingredient level (Athena SQL):** both sources are joined on the **standardized ingredient name**. This works for all products and adds the market prevalence of each ingredient from OBF.

### 7.4 Ingredient score (Athena view `ingredient_scores`)
```
lift = average rating of reviews for products containing the ingredient (per skin type)
     − average rating of all reviews (same skin type)
```
Only ingredients in **≥ 20 products and ≥ 500 reviews** are scored, so small samples cannot top the list. View `obf_prevalence` adds `obf_share`, the share of OBF products that contain the ingredient.

## 8. Results and interpretation

**Top ingredients for dry skin** (Athena, section 7 business query):

| Ingredient | Products | Reviews | Avg rating | Lift | OBF products | OBF share |
|---|---|---|---|---|---|---|
| c12-20-alkyl-glucoside | 25 | 1,147 | 4.557 | +0.266 | 6 | 2.6 % |
| salvia-officinalis-leaf-extract (sage) | 20 | 872 | 4.554 | +0.263 | 0 | 0 % |
| mandelic-acid | 28 | 1,950 | 4.542 | +0.251 | 2 | 0.9 % |
| resveratrol | 36 | 1,971 | 4.541 | +0.250 | 0 | 0 % |
| oryza-sativa-bran-oil (rice bran oil) | 22 | 1,818 | 4.541 | +0.250 | 0 | 0 % |
| castor-oil-ipdi-copolymer | 22 | 893 | 4.536 | +0.245 | 0 | 0 % |
| lilium-candidum-bulb-extract | 20 | 1,414 | 4.531 | +0.240 | 1 | 0.4 % |
| colloidal-oatmeal | 36 | 3,697 | 4.531 | +0.240 | 2 | 0.9 % |
| citrus-aurantifolia-peel-extract | 28 | 1,232 | 4.517 | +0.226 | 0 | 0 % |

**Interpretation**
- Products with these ingredients are rated about **+0.25 stars above the dry-skin average**, based on hundreds to thousands of reviews each.
- Most of them appear in **0–1 % of OBF products**: customers love them, but few products use them. **High lift + low market share = an opportunity to stand out.**
- **Recommendation for the dry-skin moisturizer:** resveratrol and colloidal oatmeal (largest evidence: 36 products each, up to 3,697 reviews) plus rice bran oil.
  - c12-20-alkyl-glucoside is an emulsifier, not an active ingredient, so it is not a key-ingredient candidate.
  - Mandelic acid is an exfoliant and fits a serum better than a moisturizer.
- Lift shows **correlation, not causation**: a product's rating also depends on price, brand and texture. The output is a shortlist for the product team, not a final formula.

## 9. Proof that the pipeline runs repeatedly

**Lambda runs** (`ingest_runs`, Athena section 6):

| run_id | started (UTC) | trigger | status | cycle | brands processed | products saved | API calls | errors |
|---|---|---|---|---|---|---|---|---|
| 20261127T113715Z | 2026-11-27 11:37 | manual | SUCCEEDED | 1 | 114 | 449 | 114 | 0 |
| 20261127T115622Z | 2026-11-27 11:56 | **schedule** | SUCCEEDED | 2 | 29 | 42 | 29 | 0 |

- The second run was **started by EventBridge, not by hand** (`trigger = schedule`).
- It **continued the brand list** from the state file (cycle 2).
- New runs add a new `raw/obf/ingest_date=...` folder and a new manifest. Glue keeps only the newest version of each product.

**Glue runs** (`run_summary`): every run appends one row, so the history of the data quality numbers is kept.

| run_ts (UTC) | products | match_rate | ingredient_coverage | OBF products | latest OBF ingest |
|---|---|---|---|---|---|
| 2026-11-27 12:00:59 | 2,420 | 0.0 | 0.943 | 235 | 2026-11-27 |
| 2026-11-27 12:19:56 | 2,420 | 0.0025 | 0.9442 | 235 | 2026-11-27 |
| 2026-11-27 12:37:24 | 2,420 | 0.0025 | 0.9442 | 235 | 2026-11-27 |
| 2026-11-27 13:01:01 | 2,420 | 0.0025 | 0.9442 | 235 | 2026-11-27 |

Screenshots are in [`docs/screenshots/`](docs/screenshots/).

## 10. Limitations and changes from the proposal

| Topic | What happened | Decision |
|---|---|---|
| **Product match rate** | The proposal targeted ≥ 70 % matched products. Matching v1 (letter-based similarity ≥ 0.85) matched 0, because names are written differently. v2 (word overlap after removing brand and size) matched 6 of 2,420 (0.25 %). | The cause is **coverage**: OBF is crowdsourced and mostly European, and only 48 of 114 brands and 235 products with ingredients exist there. Integration was **moved to the ingredient level** (KPI 5 = 70.7 %), which works for all products. Sephora's own ingredient text is the main ingredient source (KPI 2 = 94.4 %). |
| **"Sensitive" skin** | The proposal asked about dry and sensitive skin, but the dataset has only dry / oily / combination / normal. | The business question was narrowed to **dry skin**. |
| **Market share** | OBF holds 235 products, not the whole market. | `obf_share` is an **indication** of rarity, not an exact market share. |
| **Bias** | Reviews are mostly positive and cover older products. | Lift is compared with a per-skin-type baseline, with minimum 20 products and 500 reviews. |
| **Schedule** | Weekly in production; daily in the demo to collect proof runs. | Change `rate(1 day)` → `rate(7 days)` and the Glue cron to weekly. |
| **Sephora data** | A static Kaggle snapshot (2023) with no live API. | It is the evidence base; new review exports would be uploaded to `raw/sephora/reviews/` and picked up by the next Glue run. |

## 11. How to reproduce

1. **S3:** create a bucket, upload `product_info.csv` to `raw/sephora/products/` and `reviews_*.csv` to `raw/sephora/reviews/`.
2. **Lambda:** create a Python 3.12 function with `src/lambda/obf_ingest.py`, role `LabRole`, timeout 15 min, memory 512 MB and environment variable `BUCKET=<bucket>`. Add an **EventBridge trigger** `rate(1 day)` (or `rate(7 days)`).
3. **Glue:** create a Spark job (Glue 4.0, G.1X, 2 workers, role `LabRole`) with `src/glue/skin_signal_transform.py` and job parameter `--BUCKET <bucket>`. Add a **schedule** `cron(0 13 * * ? *)` that runs after the Lambda.
4. **Athena:** set the query result location to `s3://<bucket>/athena-results/` and run `src/athena/skin_signal_athena.sql` **one statement at a time**.

Local test of the Glue script (without AWS): `python src/glue/skin_signal_transform.py <local_folder_with_raw_and_curated>`.

The data files are not stored in this repository because of their size. They are available from the Kaggle link in the references and from the Open Beauty Facts API.

## 12. GenAI and synthetic data

**No synthetic data is used.** Both datasets are real: the Sephora Kaggle dataset and live Open Beauty Facts API data. Therefore there are no data-generation prompts to document.

## 13. References

1. Sephora Products and Skincare Reviews, Kaggle (nadyinky): <https://www.kaggle.com/datasets/nadyinky/sephora-products-and-skincare-reviews>
2. Open Beauty Facts data (ODbL): <https://world.openbeautyfacts.org/data>
3. Open Food Facts / Open Beauty Facts API documentation (rate limits, User-Agent): <https://openfoodfacts.github.io/openfoodfacts-server/api/>
4. DAMA UK Working Group (2013): *The Six Primary Dimensions for Data Quality Assessment*.
5. ISO/IEC 25012:2008, *Data Quality Model*: <https://iso25000.com/index.php/en/iso-25000-standards/iso-25012>
6. Wang, R. Y. & Strong, D. M. (1996): Beyond Accuracy: What Data Quality Means to Data Consumers. *Journal of Management Information Systems*, 12(4), 5–33.
7. Beyer, B. et al. (2016): *Site Reliability Engineering*, chapter "Service Level Objectives". O'Reilly / Google: <https://sre.google/sre-book/service-level-objectives/>
8. AWS Well-Architected Framework, Reliability Pillar: <https://docs.aws.amazon.com/wellarchitected/latest/reliability-pillar/welcome.html>
9. AWS pricing pages (S3, Lambda, Glue, Athena, CloudWatch) and AWS Pricing Calculator: <https://calculator.aws>

*Open Beauty Facts data is © Open Beauty Facts contributors, licensed under the Open Database License (ODbL).*
