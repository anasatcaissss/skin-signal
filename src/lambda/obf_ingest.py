"""
Skin Signal - AWS Lambda: ingest product data from the Open Beauty Facts API.

What this function does on every scheduled run:
1. Reads the list of skincare brands (built once from the Sephora product file in S3).
2. Continues from where the previous run stopped (state file in S3).
3. For each brand, calls the Open Beauty Facts search API and saves the products
   unchanged as JSON Lines in the S3 raw zone:
       raw/obf/ingest_date=YYYY-MM-DD/brand=<brand-slug>.jsonl
4. Writes a small run log ("manifest") to raw/obf_runs/ so we can prove and
   monitor that the pipeline runs again and again, not just once.

API rules we respect (Open Food Facts / Open Beauty Facts API docs):
- max 10 search requests per minute  -> we wait 7 seconds between calls (~8.5 per minute)
- a custom User-Agent that identifies the app
Lambda can run for at most 15 minutes, so one run handles roughly 100 brands and the
next run continues with the next brands.

Only standard Python libraries + boto3 (already included in the Lambda runtime),
so no extra layers or packages are needed.
"""

import csv
import io
import json
import os
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import boto3

s3 = boto3.client("s3")

# ---------- settings ----------
BUCKET = os.environ.get("BUCKET", "")
API_URL = "https://world.openbeautyfacts.org/api/v2/search"
FIELDS = ("code,product_name,brands,brands_tags,ingredients_text,"
          "ingredients_tags,categories_tags,last_modified_t")
USER_AGENT = os.environ.get(
    "USER_AGENT", "SkinSignal-StudentProject/1.0 (Corvinus University of Budapest)")
SECONDS_BETWEEN_CALLS = 7      # 60 / 7 = ~8.5 calls per minute, below the limit of 10
PAGE_SIZE = 100                # maximum products per API page
MAX_PAGES_PER_BRAND = 5        # safety limit: max 500 products per brand
STOP_WHEN_MS_LEFT = 60_000     # stop 1 minute before the 15-minute Lambda limit

PRODUCTS_KEY = "raw/sephora/products/product_info.csv"
BRANDS_KEY = "config/brands.json"
STATE_KEY = "config/obf_state.json"


# ---------- small helpers ----------
def slugify(text):
    """'La Roche-Posay' -> 'la-roche-posay', 'L'Oréal' -> 'l-oreal' (same format as OBF brand tags)."""
    text = unicodedata.normalize("NFKD", text or "").encode("ascii", "ignore").decode()
    out, prev_dash = [], False
    for ch in text.lower():
        if ch.isalnum():
            out.append(ch)
            prev_dash = False
        elif not prev_dash:
            out.append("-")
            prev_dash = True
    return "".join(out).strip("-")


def read_json(key, default):
    try:
        body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(body)
    except s3.exceptions.NoSuchKey:
        return default


def write_json(key, data):
    s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(data).encode("utf-8"))


def load_brands():
    """Skincare brands from the Sephora file. Built on the first run, then reused."""
    brands = read_json(BRANDS_KEY, None)
    if brands:
        return brands
    body = s3.get_object(Bucket=BUCKET, Key=PRODUCTS_KEY)["Body"].read().decode("utf-8")
    slugs = set()
    for row in csv.DictReader(io.StringIO(body)):
        if row.get("primary_category") == "Skincare" and row.get("brand_name"):
            slugs.add(slugify(row["brand_name"]))
    brands = sorted(s for s in slugs if s)
    write_json(BRANDS_KEY, brands)
    print(f"Built brand list from Sephora file: {len(brands)} skincare brands")
    return brands


def call_api(brand_slug, page):
    """One search request. Retries up to 3 times on rate limit (429) or server errors."""
    params = urllib.parse.urlencode({
        "brands_tags": brand_slug, "fields": FIELDS,
        "page": page, "page_size": PAGE_SIZE,
    })
    request = urllib.request.Request(f"{API_URL}?{params}", headers={"User-Agent": USER_AGENT})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(request, timeout=30) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            if err.code == 429 or err.code >= 500:
                wait = 30 * (attempt + 1)          # back off: 30 s, 60 s, 90 s
                print(f"HTTP {err.code} for {brand_slug} page {page}, retry in {wait}s")
                time.sleep(wait)
            else:
                raise
        except urllib.error.URLError as err:
            print(f"Network error for {brand_slug}: {err}, retry in 30s")
            time.sleep(30)
    raise RuntimeError(f"API failed 3 times for brand {brand_slug}")


def fetch_brand(brand_slug, stats):
    """All products of one brand (several pages if needed)."""
    products = []
    for page in range(1, MAX_PAGES_PER_BRAND + 1):
        data = call_api(brand_slug, page)
        stats["api_calls"] += 1
        time.sleep(SECONDS_BETWEEN_CALLS)          # respect the rate limit
        batch = data.get("products", [])
        products.extend(batch)
        if len(batch) < PAGE_SIZE:                 # last page reached
            break
    return products


# ---------- main ----------
def lambda_handler(event, context):
    started = datetime.now(timezone.utc)
    ingest_date = started.strftime("%Y-%m-%d")
    stats = {"api_calls": 0, "brands_processed": 0, "brands_with_products": 0,
             "products_saved": 0, "errors": 0}

    brands = load_brands()
    state = read_json(STATE_KEY, {"next_index": 0, "cycle": 1})
    i = state["next_index"]

    while context.get_remaining_time_in_millis() > STOP_WHEN_MS_LEFT:
        brand = brands[i]
        try:
            products = fetch_brand(brand, stats)
            if products:
                lines = "\n".join(json.dumps(p, ensure_ascii=False) for p in products)
                key = f"raw/obf/ingest_date={ingest_date}/brand={brand}.jsonl"
                s3.put_object(Bucket=BUCKET, Key=key, Body=lines.encode("utf-8"))
                stats["brands_with_products"] += 1
                stats["products_saved"] += len(products)
        except Exception as err:                   # one bad brand must not stop the run
            print(f"ERROR brand={brand}: {err}")
            stats["errors"] += 1
        stats["brands_processed"] += 1
        i += 1
        if i >= len(brands):                       # whole brand list done -> new cycle
            i = 0
            state["cycle"] += 1
            break

    state["next_index"] = i
    write_json(STATE_KEY, state)

    finished = datetime.now(timezone.utc)
    manifest = {
        "run_id": started.strftime("%Y%m%dT%H%M%SZ"),
        "started_at": started.strftime("%Y-%m-%d %H:%M:%S"),
        "finished_at": finished.strftime("%Y-%m-%d %H:%M:%S"),
        "ingest_date": ingest_date,
        "status": "SUCCEEDED" if stats["errors"] == 0 else "PARTIAL",
        "trigger": "schedule" if event.get("source") == "aws.events" else "manual",
        "cycle": state["cycle"],
        "next_index": i,
        "total_brands": len(brands),
        **stats,
    }
    write_json(f"raw/obf_runs/run_{manifest['run_id']}.json", manifest)
    print(json.dumps(manifest))
    return manifest
