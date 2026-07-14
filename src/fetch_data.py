import urllib.request
import urllib.parse
import os
import sys
import io

import pandas as pd

# --- Source 1: TLC CloudFront (modern zone-ID Parquet, 2024) ---
# these files already come as parquet with a PULocationID column, so they
# route through the modern/ID path in the engine.
TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"

# --- Source 2: NYC Open Data / Socrata (legacy raw-GPS, 2015) ---
# the TLC replaced all its historical parquet files with the zone-ID schema
# back in 2022, so the ORIGINAL lat/long coordinates aren't on CloudFront
# anymore. NYC Open Data still hosts the 2015 data in its original form with
# pickup_longitude / pickup_latitude, so that's where the legacy GPS files
# come from. it's served as CSV via the Socrata API, so those get converted
# to parquet locally before the engine sees them.
SOCRATA_2015_YELLOW = "https://data.cityofnewyork.us/resource/2yzn-sicd.csv"

OUTPUT_DIR = "../data/sample"

# the quick test set: one file of EACH schema era, so a fresh load can
# exercise both engine paths. 2024-01 (modern zone-ID, from TLC) routes down
# the ID path; 2015-01 (legacy raw-GPS, from Socrata) routes down the GPS
# path. this is what makes smoke_test.py hit both joins right after a first
# `python fetch_data.py`, with no --full needed.
TEST_FILES = [
    ("yellow", 2024, 1),
]
TEST_SOCRATA_MONTHS = [1]  # one 2015 month for the legacy GPS path

# the full dataset used for the real benchmarks. sized to process >170M
# records total across both engine paths:
#   modern (ID route):  2022 + 2023 + 2024, all months, from TLC  (~119M rows)
#   legacy (GPS route): all 12 months of 2015, from Socrata       (~72M rows)
# TLC replaced every historical parquet with the zone-ID schema in 2022, so
# ALL CloudFront files (any year) route down the modern/ID path - that's why
# extra modern volume is just more TLC years, while the legacy GPS rows have
# to come from Socrata's original-format 2015 dataset.
FULL_TLC_MODERN_YEARS = [2022, 2023, 2024]
FULL_TLC_FILES = [("yellow", year, month)
                  for year in FULL_TLC_MODERN_YEARS
                  for month in range(1, 13)]
FULL_SOCRATA_MONTHS = list(range(1, 13))  # 2015 months to pull from Socrata

# how many rows to pull per 2015 month. each 2015 month has ~12.2M rows
# available; 6M/month across 12 months gives ~72M legacy records, which
# (with the modern years above) puts the total comfortably over 170M. raise
# toward ~12M for the full 2015 set, but the single-request Socrata pull gets
# heavy past this (see download_socrata_2015_month).
SOCRATA_ROWS_PER_MONTH = 6_000_000


def download_tlc_file(taxi_type, year, month):
    """Downloads a modern zone-ID parquet file straight from TLC's CloudFront."""
    filename = f"{taxi_type}_tripdata_{year}-{month:02d}.parquet"
    url = f"{TLC_BASE_URL}/{filename}"
    output_path = os.path.join(OUTPUT_DIR, filename)

    if os.path.exists(output_path):
        print(f"Already have {filename}, skipping.")
        return

    print(f"Downloading {filename} from TLC...")
    urllib.request.urlretrieve(url, output_path)

    size_mb = os.path.getsize(output_path) / (1024 * 1024)
    print(f"Done! Saved {filename} ({size_mb:.2f} MB)")


def download_socrata_2015_month(month):
    """
    Pulls one month of 2015 yellow-taxi data (raw GPS schema) from NYC Open
    Data as CSV, keeps just the columns the engine needs, and writes it out
    as parquet so it lands in the same folder as the TLC files. The engine's
    schema router then sends it down the legacy GPS path automatically
    because it has pickup_longitude instead of PULocationID.
    """
    filename = f"yellow_tripdata_2015-{month:02d}.parquet"
    output_path = os.path.join(OUTPUT_DIR, filename)

    if os.path.exists(output_path):
        print(f"Already have {filename}, skipping.")
        return

    # Socrata's SoQL: grab the 4 fields the engine actually uses, filtered to
    # the target month, capped at SOCRATA_ROWS_PER_MONTH. the date_extract_m
    # function filters by calendar month on the pickup timestamp. NOTE: this
    # dataset names the pickup timestamp `pickup_datetime` (not the TLC
    # parquet's `tpep_pickup_datetime`).
    params = {
        "$select": "pickup_longitude,pickup_latitude,passenger_count,trip_distance",
        "$where": f"date_extract_m(pickup_datetime)={month}",
        "$limit": str(SOCRATA_ROWS_PER_MONTH),
    }
    url = f"{SOCRATA_2015_YELLOW}?{urllib.parse.urlencode(params)}"

    print(f"Downloading 2015-{month:02d} from NYC Open Data (up to {SOCRATA_ROWS_PER_MONTH:,} rows)...")
    req = urllib.request.Request(url, headers={"User-Agent": "spatial-query-engine-fetch"})
    # generous timeout: at 6M rows/month Socrata can take a while to start
    # streaming the (~270MB) CSV response before the first byte arrives.
    with urllib.request.urlopen(req, timeout=900) as resp:
        csv_bytes = resp.read()

    # CSV -> DataFrame -> parquet. the engine casts these columns itself, so
    # no need to be fussy about dtypes here.
    df = pd.read_csv(io.BytesIO(csv_bytes))
    df.to_parquet(output_path, index=False)

    size_mb = os.path.getsize(output_path) / (1024 * 1024)
    print(f"Done! Saved {filename} ({len(df):,} rows, {size_mb:.2f} MB)")


def download_files(tlc_files, socrata_months):
    if not os.path.exists(OUTPUT_DIR):
        os.makedirs(OUTPUT_DIR)

    for taxi_type, year, month in tlc_files:
        download_tlc_file(taxi_type, year, month)

    for month in socrata_months:
        download_socrata_2015_month(month)


if __name__ == "__main__":
    # python fetch_data.py         -> one file per era (2024-01 ID + 2015-01 GPS)
    # python fetch_data.py --full  -> full dataset: 2022-2024 (modern) + 2015 (legacy GPS)
    if len(sys.argv) > 1 and sys.argv[1] == "--full":
        years = "+".join(str(y) for y in FULL_TLC_MODERN_YEARS)
        print(f"Downloading FULL dataset: {len(FULL_TLC_FILES)} modern files ({years}) "
              f"+ {len(FULL_SOCRATA_MONTHS)} legacy GPS files (2015)...\n")
        download_files(FULL_TLC_FILES, FULL_SOCRATA_MONTHS)
    else:
        print(f"Downloading TEST files: {len(TEST_FILES)} modern (2024-01, ID path) "
              f"+ {len(TEST_SOCRATA_MONTHS)} legacy GPS (2015-01, GPS path).")
        print("Run 'python fetch_data.py --full' to grab the complete dataset (2022-2024 + 2015).\n")
        download_files(TEST_FILES, TEST_SOCRATA_MONTHS)