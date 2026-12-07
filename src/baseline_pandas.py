import time
from pathlib import Path

import pandas as pd

BATCHES_DIR = Path("data/batches")
OUTPUT_DIR = Path("data/baseline_output")

TABLES_PK: dict[str, list[str]] = {
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "customers": ["customer_id"],
    "products": ["product_id"],
}


def run_full_refresh_once() -> tuple[float, dict[str, int]]:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    start = time.perf_counter()
    row_counts: dict[str, int] = {}

    for table_name, pk_cols in TABLES_PK.items():
        files = sorted((BATCHES_DIR / table_name).rglob("*.csv"))
        if not files:
            raise FileNotFoundError(
                f"No se encontraron CSVs para '{table_name}' en {BATCHES_DIR}"
            )

        df = pd.concat((pd.read_csv(f) for f in files), ignore_index=True)

        if table_name == "orders":
            df["order_purchase_timestamp"] = pd.to_datetime(
                df["order_purchase_timestamp"], errors="coerce"
            )
        elif table_name == "order_items":
            df["price"] = pd.to_numeric(df["price"], errors="coerce")
            df["freight_value"] = pd.to_numeric(df["freight_value"], errors="coerce")

        df = df.drop_duplicates(subset=pk_cols, keep="last")
        df.to_csv(OUTPUT_DIR / f"{table_name}_full.csv", index=False)
        row_counts[table_name] = len(df)

    elapsed = time.perf_counter() - start
    return elapsed, row_counts


def main(runs: int = 3) -> None:
    times: list[float] = []
    last_counts: dict[str, int] = {}

    for i in range(1, runs + 1):
        elapsed, last_counts = run_full_refresh_once()
        times.append(elapsed)
        print(f"Corrida {i}/{runs} (full-refresh pandas): {elapsed:.2f} s")

    avg_time = sum(times) / len(times)
    print(f"\nPromedio full-refresh pandas ({runs} corridas): {avg_time:.2f} s")
    print("Filas deduplicadas por tabla:")
    for table_name, count in last_counts.items():
        print(f"  - {table_name}: {count:,}")


if __name__ == "__main__":
    main()