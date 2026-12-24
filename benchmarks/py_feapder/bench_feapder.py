#!/usr/bin/env python3
"""
End-to-end local crawl benchmark for Python feapder (AirSpider) hitting the
exact same local mockserver as crawl_anansi and crawl_colly with identical
concurrency (16 workers), CSS extraction, URL deduplication, and structured
item emission.
"""

import argparse
import importlib.metadata
import json
import os
import sys
import threading
import time
import warnings
from typing import Dict, List
from urllib.parse import urljoin

warnings.filterwarnings("ignore", category=SyntaxWarning)

# Ensure local directory is importable and prevent __main__ double-import when
# feapder's ItemBuffer imports "bench_feapder.CountingPipeline" by dotted path.
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)
if __name__ == "__main__":
    sys.modules["bench_feapder"] = sys.modules[__name__]

import feapder
from feapder.dedup import Dedup
from feapder.pipelines import BasePipeline


class ProductItem(feapder.Item):
    __table_name__ = "benchmark_products"

    def __init__(self):
        self.id = 0
        self.sku = ""
        self.title = ""
        self.price = ""
        self.category = ""
        self.link_count = 0
        self.url = ""


_STATE_LOCK = threading.Lock()
_STATS = {
    "seen": {},
    "writes": 0,
    "batches": 0,
    "last_item_t": 0.0,
    "expected": 0,
    "spider": None,
}


class CountingPipeline(BasePipeline):
    def save_items(self, table, items: List[Dict]) -> bool:
        now = time.perf_counter()
        batch_len = len(items)
        with _STATE_LOCK:
            _STATS["batches"] += 1
            _STATS["writes"] += batch_len
            seen = _STATS["seen"]
            for row in items:
                seen[int(row.get("id", 0))] = int(row.get("link_count", 0))
            _STATS["last_item_t"] = now
            if len(seen) >= _STATS["expected"] and _STATS["spider"] is not None:
                _STATS["spider"]._stop_spider = True
        return True

    def close(self):
        pass


def parse_page_id(url: str) -> int:
    marker = "/page/"
    idx = url.rfind(marker)
    if idx < 0:
        return 0
    rest = url[idx + len(marker) :]
    for sep in ("?", "#", "/"):
        pos = rest.find(sep)
        if pos >= 0:
            rest = rest[:pos]
    return int(rest) if rest.isdigit() else 0


class BenchAirSpider(feapder.AirSpider):
    __custom_setting__ = {
        "LOG_LEVEL": "ERROR",
        "LOG_IS_WRITE_TO_CONSOLE": False,
        "LOG_IS_WRITE_TO_FILE": False,
        "USE_SESSION": True,
        "SPIDER_SLEEP_TIME": 0,
        "REQUEST_FILTER_ENABLE": True,
        "REQUEST_FILTER_SETTING": {
            "filter_type": Dedup.MemoryFilter,
            "initial_capacity": 100_000,
            "error_rate": 0.00001,
        },
        "ITEM_PIPELINES": ["bench_feapder.CountingPipeline"],
        "ITEM_UPLOAD_BATCH_MAX_SIZE": 100,
        "ITEM_UPLOAD_INTERVAL": 0.05,
        "SPIDER_MAX_RETRY_TIMES": 2,
        "SAVE_FAILED_REQUEST": False,
    }

    def __init__(self, index_url: str, thread_count: int = 16):
        self._index_url = index_url
        super().__init__(thread_count=thread_count)

    def start_requests(self):
        yield feapder.Request(
            self._index_url,
            callback=self.parse_index,
            use_session=True,
            random_user_agent=False,
        )

    def parse_index(self, request, response):
        hrefs = response.css("a::attr(href)").extract()
        for href in hrefs:
            abs_url = urljoin(response.url, href)
            if "/page/" in abs_url:
                yield feapder.Request(
                    abs_url,
                    callback=self.parse_page,
                    use_session=True,
                    random_user_agent=False,
                )

    def parse_page(self, request, response):
        title = (response.css("h1.title::text").extract_first() or "").strip()
        price = (response.css("span.price::text").extract_first() or "").strip()
        sku = (response.css("span.sku::text").extract_first() or "").strip()
        category = (response.css("span.category::text").extract_first() or "").strip()
        hrefs = response.css("a::attr(href)").extract()

        links = []
        for href in hrefs:
            abs_url = urljoin(response.url, href)
            if abs_url:
                links.append(abs_url)
                if "/page/" in abs_url:
                    yield feapder.Request(
                        abs_url,
                        callback=self.parse_page,
                        use_session=True,
                        random_user_agent=False,
                    )

        item = ProductItem()
        item.id = parse_page_id(response.url)
        item.sku = sku
        item.title = title
        item.price = price
        item.category = category
        item.link_count = len(links)
        item.url = response.url
        yield item


def main():
    parser = argparse.ArgumentParser(description="Benchmark feapder AirSpider against mockserver")
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--pages", type=int, default=2000)
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--startup-only", action="store_true")
    args = parser.parse_args()

    index_url = args.base_url.rstrip("/") + "/index"
    spider = BenchAirSpider(index_url=index_url, thread_count=args.concurrency)

    if args.startup_only:
        print("ready")
        return

    with _STATE_LOCK:
        _STATS["seen"] = {}
        _STATS["writes"] = 0
        _STATS["batches"] = 0
        _STATS["last_item_t"] = 0.0
        _STATS["expected"] = args.pages
        _STATS["spider"] = spider

    t0 = time.perf_counter()
    spider.start()
    spider.join()
    t_end = time.perf_counter()

    with _STATE_LOCK:
        seen = _STATS["seen"]
        unique_items = len(seen)
        raw_writes = _STATS["writes"]
        batches = _STATS["batches"]
        id_sum = sum(seen.keys())
        links = sum(seen.values())
        last_item_t = _STATS["last_item_t"]

    want_links = args.pages * 30
    want_id_sum = args.pages * (args.pages - 1) // 2
    if unique_items != args.pages or links != want_links or id_sum != want_id_sum:
        print(
            f"bench_feapder: checksum mismatch: items={unique_items} (want {args.pages}), "
            f"links={links} (want {want_links}), id_sum={id_sum} (want {want_id_sum}), raw_writes={raw_writes}",
            file=sys.stderr,
        )
        sys.exit(1)

    total_elapsed = t_end - t0
    active_elapsed = (last_item_t - t0) if last_item_t > t0 else total_elapsed
    unique_pages = unique_items + 1  # N unique product pages + 1 /index page
    raw_pages = raw_writes + 1

    out = {
        "framework": f"feapder {importlib.metadata.version('feapder')}",
        "pages": unique_pages,
        "raw_pages": raw_pages,
        "items": unique_items,
        "raw_writes": raw_writes,
        "batches": batches,
        "links": links,
        "id_sum": id_sum,
        "active_elapsed_ms": round(active_elapsed * 1000.0, 3),
        "active_qps": round(unique_pages / active_elapsed, 2),
        "elapsed_ms": round(total_elapsed * 1000.0, 3),
        "qps": round(unique_pages / total_elapsed, 2),
        "raw_qps": round(raw_pages / active_elapsed, 2),
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main()
