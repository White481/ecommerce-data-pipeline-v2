"""Split the Olist orders CSV into one file per purchase day.

Simulates a source system that drops a new file every day, so later
loads can be incremental. Output: data/landing/orders/YYYY-MM-DD.csv
"""

import sys
from pathlib import Path

import pandas as pd

SOURCE = Path("data/olist/olist_orders_dataset.csv")
LANDING = Path("data/landing/orders")


def split(source: Path = SOURCE, landing: Path = LANDING) -> int:
    # dtype=str: keep every value exactly as it arrived (raw layer rule)
    df = pd.read_csv(source, dtype=str)                          # (1)

    # "2017-10-02 10:56:33" -> "2017-10-02"
    day = df["order_purchase_timestamp"].str[:10]               # (2)

    landing.mkdir(parents=True, exist_ok=True)
    for batch_date, rows in df.groupby(day):                     # (3)
        rows.to_csv(landing / f"{batch_date}.csv", index=False)    # (4)

    return day.nunique()


def main() -> int:
    n = split()
    print(f"Wrote {n} daily files to {LANDING}")
    return 0


if __name__ == "__main__":
    sys.exit(main())