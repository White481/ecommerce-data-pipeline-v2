"""Download the Olist Brazilian E-commerce dataset (Kaggle) into data/olist/.

The raw files are not committed to Git (see .gitignore): anyone can rebuild
them with `make download`, which keeps the repo small and the source traceable.

Kaggle may ask for credentials. Put ONE of these in .env (see .env.example):
  KAGGLE_API_TOKEN=...                    (token from kaggle.com > Settings > API)
  KAGGLE_USERNAME=... and KAGGLE_KEY=...  (legacy kaggle.json values)
Or download the zip by hand and unzip the CSVs into data/olist/.
"""

import sys
from pathlib import Path

from dotenv import load_dotenv

DATASET = "olistbr/brazilian-ecommerce"
DEST_DIR = Path("data/olist")

# 9 tables: orders sit in the middle, everything else joins to them
EXPECTED_FILES = {
    "olist_orders_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_order_reviews_dataset.csv",
    "olist_customers_dataset.csv",
    "olist_sellers_dataset.csv",
    "olist_products_dataset.csv",
    "olist_geolocation_dataset.csv",
    "product_category_name_translation.csv",
}


def missing_files(directory: Path) -> set[str]:
    """Names from EXPECTED_FILES that are not in directory."""
    present = {p.name for p in directory.glob("*.csv")} if directory.exists() else set()
    return EXPECTED_FILES - present


def main() -> int:
    if not missing_files(DEST_DIR):
        print(f"All {len(EXPECTED_FILES)} Olist files already in {DEST_DIR}, skipping download.")
        return 0

    load_dotenv()  # kagglehub reads KAGGLE_* from the environment
    import kagglehub  # imported here so the tests do not need network or credentials

    print(f"Downloading {DATASET} from Kaggle ...")
    kagglehub.dataset_download(DATASET, output_dir=str(DEST_DIR))

    missing = missing_files(DEST_DIR)
    if missing:
        print(f"Download finished but these files are missing: {sorted(missing)}")
        return 1
    print(f"Saved {len(EXPECTED_FILES)} CSV files to {DEST_DIR}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
