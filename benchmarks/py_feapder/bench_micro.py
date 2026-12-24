#!/usr/bin/env python3
"""
Pure CPU & memory micro-benchmarks for Python feapder on the exact same 26 KiB
HTML and 9 KiB JSON fixtures served by mockserver:
  1. feapder.network.response.Response CSS & XPath (lxml/parsel) parsing
  2. Python json.loads on 9 KiB JSON API fixture
  3. Multi-scale URL deduplication (10k / 100k / 1M URLs) speed & exact memory (tracemalloc)
  4. Multi-scale feapder.Item creation & to_dict serialization (1k / 10k / 100k items)
"""

import argparse
import gc
import importlib.metadata
import json
import platform
import resource
import sys
import time
import tracemalloc
import urllib.request
import warnings

warnings.filterwarnings("ignore", category=SyntaxWarning)

import feapder
from feapder.network.response import Response
import requests


class BenchProductItem(feapder.Item):
    __table_name__ = "benchmark_products"

    def __init__(self, idx: int = 0):
        self.id = idx
        self.sku = f"SKU-{idx:06d}"
        self.title = f"Anansi Benchmark Product #{idx}"
        self.price = f"${10 + (idx % 900)}.{(idx * 7) % 100:02d}"
        self.category = CATEGORIES[idx % len(CATEGORIES)]
        self.link_count = 30
        self.url = f"http://127.0.0.1/page/{idx}"


CATEGORIES = (
    "networking",
    "storage",
    "compute",
    "security",
    "observability",
    "databases",
    "messaging",
    "edge",
    "containers",
    "automation",
)


def make_feapder_response(url: str, body: bytes, content_type: str) -> Response:
    raw = requests.Response()
    raw.status_code = 200
    raw.url = url
    raw.headers["Content-Type"] = content_type
    raw._content = body
    raw.encoding = "utf-8"
    return Response(raw)


def bench_html_css(html_bytes: bytes, base_url: str, iters: int = 400):
    page_url = f"{base_url}/page/42"
    # Warmup
    r = make_feapder_response(page_url, html_bytes, "text/html; charset=utf-8")
    _ = r.css("h1.title::text").extract_first()

    t0 = time.perf_counter()
    link_count = 0
    for _ in range(iters):
        resp = make_feapder_response(page_url, html_bytes, "text/html; charset=utf-8")
        _ = resp.css("h1.title::text").extract_first()
        _ = resp.css("span.price::text").extract_first()
        _ = resp.css("span.sku::text").extract_first()
        _ = resp.css("span.category::text").extract_first()
        links = resp.css("a::attr(href)").extract()
        link_count = len(links)
    dt = time.perf_counter() - t0
    return {
        "name": "feapder.Response CSS (parsel/lxml)",
        "iters": iters,
        "ns_per_op": round((dt / iters) * 1e9, 1),
        "ops_per_sec": round(iters / dt, 1),
        "links": link_count,
        "payload_bytes": len(html_bytes),
    }


def bench_html_xpath(html_bytes: bytes, base_url: str, iters: int = 400):
    page_url = f"{base_url}/page/42"
    t0 = time.perf_counter()
    link_count = 0
    for _ in range(iters):
        resp = make_feapder_response(page_url, html_bytes, "text/html; charset=utf-8")
        _ = resp.xpath("//h1[@class='title']/text()").extract_first()
        _ = resp.xpath("//span[@class='price']/text()").extract_first()
        _ = resp.xpath("//span[@class='sku']/text()").extract_first()
        _ = resp.xpath("//span[@class='category']/text()").extract_first()
        links = resp.xpath("//a/@href").extract()
        link_count = len(links)
    dt = time.perf_counter() - t0
    return {
        "name": "feapder.Response XPath (lxml)",
        "iters": iters,
        "ns_per_op": round((dt / iters) * 1e9, 1),
        "ops_per_sec": round(iters / dt, 1),
        "links": link_count,
        "payload_bytes": len(html_bytes),
    }


def bench_json_loads(json_bytes: bytes, iters: int = 5000):
    t0 = time.perf_counter()
    last_id = 0
    for _ in range(iters):
        obj = json.loads(json_bytes)
        last_id = obj["id"]
    dt = time.perf_counter() - t0
    return {
        "name": "Python json.loads (10 KiB JSON)",
        "iters": iters,
        "ns_per_op": round((dt / iters) * 1e9, 1),
        "ops_per_sec": round(iters / dt, 1),
        "sample_id": last_id,
        "payload_bytes": len(json_bytes),
    }


def bench_dedup(count: int):
    urls = [
        f"https://catalog-{i % 32:02d}.bench.local/category/{CATEGORIES[i % len(CATEGORIES)]}/page/{i:07d}?ref=nav&sort=rank"
        for i in range(count)
    ]
    gc.collect()

    # Measure pure insert + lookup speed without tracemalloc instrumentation overhead.
    t0 = time.perf_counter()
    seen = set()
    for u in urls:
        seen.add(u)
    t_insert = time.perf_counter() - t0

    t1 = time.perf_counter()
    hits = 0
    for u in urls:
        if u in seen:
            hits += 1
    t_lookup = time.perf_counter() - t1
    del seen
    gc.collect()

    # Measure exact live set table overhead (excluding existing URL strings).
    tracemalloc.start()
    cur_before, _ = tracemalloc.get_traced_memory()
    table_set = set(urls)
    cur_after, _ = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    delta_bytes = max(0, cur_after - cur_before)
    del table_set, urls
    gc.collect()

    # Match Go's full-storage comparison (set structure + owned URL strings).
    tracemalloc.start()
    c0, _ = tracemalloc.get_traced_memory()
    owned_set = {
        f"https://catalog-{i % 32:02d}.bench.local/category/{CATEGORIES[i % len(CATEGORIES)]}/page/{i:07d}?ref=nav&sort=rank"
        for i in range(count)
    }
    c1, _ = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    owned_bytes = max(0, c1 - c0)
    del owned_set
    gc.collect()

    total_ms = (t_insert + t_lookup) * 1000.0
    return {
        "name": f"Python set ({count:,} URLs)",
        "count": count,
        "hits": hits,
        "insert_ms": round(t_insert * 1000.0, 3),
        "lookup_ms": round(t_lookup * 1000.0, 3),
        "total_ms": round(total_ms, 3),
        "insert_ns_per_op": round((t_insert / count) * 1e9, 1),
        "lookup_ns_per_op": round((t_lookup / count) * 1e9, 1),
        "set_table_only_mib": round(delta_bytes / (1024 * 1024), 2),
        "total_with_strings_mib": round(owned_bytes / (1024 * 1024), 2),
        "bytes_per_url": round(owned_bytes / count, 1),
    }


def bench_items(count: int, rounds: int = 5):
    gc.collect()
    # Measure pure serialization speed without tracemalloc overhead.
    best_dt = float("inf")
    last_len = 0
    for _ in range(rounds):
        t0 = time.perf_counter()
        rows = [BenchProductItem(i).to_dict for i in range(count)]
        dt = time.perf_counter() - t0
        last_len = len(rows)
        if dt < best_dt:
            best_dt = dt
        del rows

    gc.collect()
    tracemalloc.start()
    c0, _ = tracemalloc.get_traced_memory()
    rows = [BenchProductItem(i).to_dict for i in range(count)]
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    del rows
    gc.collect()

    return {
        "name": f"feapder.Item x {count:,} -> List[Dict] (to_dict)",
        "count": last_len,
        "best_ms": round(best_dt * 1000.0, 3),
        "items_per_sec": round(count / best_dt, 1),
        "peak_traced_mib": round(max(0, peak - c0) / (1024 * 1024), 2),
    }


def main():
    parser = argparse.ArgumentParser(description="Python feapder micro-benchmarks")
    parser.add_argument("--base-url", required=True, help="mockserver base URL")
    args = parser.parse_args()

    base = args.base_url.rstrip("/")
    with urllib.request.urlopen(f"{base}/page/42", timeout=10) as r:
        html_bytes = r.read()
    with urllib.request.urlopen(f"{base}/api/item/42", timeout=10) as r:
        json_bytes = r.read()

    rss_raw = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    rss_mib = rss_raw / (1024 * 1024) if sys.platform == "darwin" else rss_raw / 1024.0

    results = {
        "python_version": platform.python_version(),
        "feapder_version": importlib.metadata.version("feapder"),
        "lxml_version": importlib.metadata.version("lxml"),
        "parsel_version": importlib.metadata.version("parsel"),
        "html_css": bench_html_css(html_bytes, base),
        "html_xpath": bench_html_xpath(html_bytes, base),
        "json_loads": bench_json_loads(json_bytes),
        "dedup": {
            "10k": bench_dedup(10_000),
            "100k": bench_dedup(100_000),
            "1M": bench_dedup(1_000_000),
        },
        "items": {
            "1k": bench_items(1_000, rounds=7),
            "10k": bench_items(10_000, rounds=5),
            "100k": bench_items(100_000, rounds=3),
        },
        "process_peak_rss_mib": round(rss_mib, 2),
    }
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
