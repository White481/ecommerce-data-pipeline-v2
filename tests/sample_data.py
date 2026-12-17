"""Small but realistic Olist rows, shared by the unit and integration tests.

`python -m tests.sample_data DIR` writes them as the 9 Olist CSV files, so CI
can run the whole pipeline without the Kaggle dataset.
"""

import csv
import sys
from pathlib import Path

from ingest.tables import TABLES

# Includes the awkward cases found in the real data
ROWS = {
    "orders": [
        ["o1", "c1", "delivered", "2017-10-02 10:56:33", "2017-10-02 11:07:15",
         "2017-10-04 19:55:00", "2017-10-10 21:25:13", "2017-10-18 00:00:00"],
        ["o2", "c2", "delivered", "2018-07-24 20:41:37", "2018-07-26 03:24:27",
         "2018-07-26 14:31:00", "2018-08-07 15:27:45", "2018-08-13 00:00:00"],
        # not delivered yet: empty dates must become NULL
        ["o3", "c3", "shipped", "2018-08-08 08:38:49", "2018-08-08 08:55:23",
         "2018-08-08 13:50:00", "", "2018-09-04 00:00:00"],
    ],
    "order_items": [
        ["o1", "1", "p1", "s1", "2017-10-06 11:07:15", "29.99", "8.72"],
        ["o2", "1", "p2", "s2", "2018-07-30 03:24:27", "118.70", "22.76"],
        ["o2", "2", "p2", "s2", "2018-07-30 03:24:27", "118.70", "22.76"],
    ],
    "order_payments": [
        ["o1", "1", "credit_card", "1", "18.12"],
        ["o1", "2", "voucher", "1", "2.00"],
        ["o2", "1", "boleto", "1", "259.83"],
    ],
    "order_reviews": [
        ["r1", "o1", "4", "", "", "2017-10-11 00:00:00", "2017-10-12 03:43:48"],
        # comma, quotes and a line break inside the comment
        ["r2", "o2", "5", "ótimo", 'Chegou rápido, "perfeito".\nRecomendo', "2018-08-08 00:00:00",
         "2018-08-08 18:37:50"],
        # same review_id for another order: allowed, the key is (review_id, order_id)
        ["r2", "o3", "5", "", "", "2018-08-08 00:00:00", "2018-08-08 18:37:50"],
    ],
    "customers": [
        ["c1", "u1", "01037", "sao paulo", "SP"],  # leading zero must survive
        ["c2", "u2", "75265", "sao luis", "MA"],
        ["c3", "u1", "01037", "sao paulo", "SP"],  # same person, new customer_id
    ],
    "sellers": [["s1", "13023", "campinas", "SP"], ["s2", "04195", "sao paulo", "SP"]],
    "products": [
        ["p1", "perfumaria", "40", "287", "1", "225", "16", "10", "14"],
        ["p2", "", "", "", "", "700", "31", "13", "20"],  # missing category/text stats
    ],
    "product_category_name_translation": [
        ["perfumaria", "perfumery"],
        ["beleza_saude", "health_beauty"],
    ],
    "geolocation": [
        ["01037", "-23.545621", "-46.639292", "sao paulo", "SP"],
        ["01037", "-23.545621", "-46.639292", "sao paulo", "SP"],  # exact duplicate
        ["75265", "-16.744", "-48.514", "sao luis", "MA"],
    ],
}


def write_all(directory: Path) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    for spec in TABLES:
        with (directory / spec.file).open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(spec.columns)
            writer.writerows(ROWS[spec.name])


if __name__ == "__main__":
    write_all(Path(sys.argv[1]))
