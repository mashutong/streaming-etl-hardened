"""Live memory benchmark comparing naive list-buffered ETL vs disk-streaming generator ETL."""
from __future__ import annotations

import csv
import os
import tempfile
import time
import tracemalloc
import urllib.parse
from pipeline import stream_filter_and_score


def write_synthetic_csv(path: str, n_rows: int = 200_000) -> None:
    with open(path, "w", encoding="utf-8") as f:
        f.write("item_id,price,metric,category,notes\n")
        for i in range(n_rows):
            price = 12.0 + (i % 90)
            metric = 950.0 if (i % 1000 == 0) else (50.0 + (i % 200))
            f.write(f"sku-{i:06d},{price:.2f},{metric:.1f},cat-{i%12},standard listing metadata payload {i}\n")


def naive_etl(path: str, min_score: float = 80.0, max_price: float = 50.0):
    with open(path, "r", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    enriched = []
    for r in rows:
        key = r["item_id"]
        price = float(r["price"])
        metric = float(r["metric"])
        url = "https://example.com/item/" + urllib.parse.quote(key, safe="")
        enriched.append({"key": key, "price": price, "score": metric / (price ** 0.5), "url": url})
    return [x for x in enriched if x["price"] <= max_price and x["score"] >= min_score]


def run_benchmark(n_rows: int = 200_000) -> dict:
    fd, tmp_path = tempfile.mkstemp(suffix=".csv")
    os.close(fd)
    try:
        write_synthetic_csv(tmp_path, n_rows)

        tracemalloc.start()
        t0 = time.perf_counter()
        naive_res = naive_etl(tmp_path)
        naive_sec = time.perf_counter() - t0
        _, naive_peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        tracemalloc.start()
        t1 = time.perf_counter()
        with open(tmp_path, "r", encoding="utf-8") as f:
            stream_res, stats = stream_filter_and_score(f)
        stream_sec = time.perf_counter() - t1
        _, stream_peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        assert len(naive_res) == len(stream_res)
        res = {
            "rows": n_rows,
            "matched_candidates": len(stream_res),
            "naive_peak_mib": round(naive_peak / (1024 * 1024), 2),
            "stream_peak_mib": round(stream_peak / (1024 * 1024), 3),
            "memory_reduction_x": round(naive_peak / max(stream_peak, 1), 1),
            "naive_sec": round(naive_sec, 3),
            "stream_sec": round(stream_sec, 3),
            "stats": stats,
        }
        print(res)
        return res
    finally:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)


if __name__ == "__main__":
    run_benchmark()
