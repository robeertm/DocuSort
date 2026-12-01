#!/usr/bin/env python3
"""Library/search load benchmark with a large synthetic stock.

    python scripts/bench_library.py [--docs 5000] [--runs 5] [--json out.json]

Seeds N synthetic documents into a throw-away data folder, starts the app, and
measures in WebKit at 390 px (touch, iPhone profile) with a simulated slow
connection (150 ms round trip, 1.6 Mbit/s down, applied per response; requests are
serialised, which is conservative):

  * list   - /library cold load until the first card is visible
  * search - typing a word into the search field until the grid is replaced
  * server - time to first byte and body size of both answers (no throttling)

Median over --runs. BENCH_SEED_DB=<file> caches the seeded database. WebKit comes from PLAYWRIGHT_BROWSERS_PATH; if WebKit is
missing the script falls back to Chromium and says so.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import socket
import statistics
import tempfile
import threading
import time
import urllib.request
from pathlib import Path

import uvicorn

from docusort import auth
from docusort.config import load_config
from docusort.db import Database, DocumentRecord

REPO = Path(__file__).resolve().parent.parent
RTT_S, BYTES_PER_S = 0.150, 200_000
WORDS = ("Rechnung Vertrag Versicherung Strom Telefon Miete Steuer Bescheid Kontoauszug Mahnung "
         "Kuendigung Angebot Lieferung Garantie Gutschrift Zahlung Beitrag Police Antrag").split()
SENDERS = ["Stadtwerke Nord", "Beispiel GmbH", "Muster AG", "Versicherung Alpha", "Telefon Beta",
           "Vermieter Gamma", "Finanzamt", "Bank Delta"]
CATS = ["Rechnungen", "Vertraege", "Versicherungen", "Steuern", "Bank", "Sonstiges"]


def seed(db: Database, n: int) -> None:
    rnd = random.Random(1581)
    for i in range(n):
        subj = " ".join(rnd.choice(WORDS) for _ in range(rnd.randint(2, 5))) + f" {i}"
        text = " ".join(rnd.choice(WORDS) for _ in range(rnd.randint(300, 600)))
        db.insert_document(DocumentRecord(
            filename=f"d{i}.pdf", original_name=f"d{i}.pdf", category=rnd.choice(CATS),
            doc_date=f"{rnd.randint(2015, 2026)}-{rnd.randint(1, 12):02d}-{rnd.randint(1, 28):02d}",
            sender=rnd.choice(SENDERS), subject=subj, confidence=0.9,
            reasoning="Synthetic " * 20, library_path="", processed_path="", file_size=1,
            page_count=2, ocr_used=False, model="t", input_tokens=0, output_tokens=0, cost_usd=0.0,
            status="filed", content_hash=f"h{i}", extracted_text=text,
            tags=json.dumps(rnd.sample(WORDS, 2)) if hasattr(DocumentRecord, "tags") else "[]"))


def start(tmp: Path, n: int):
    cfg_dir = tmp / "config"
    shutil.copytree(REPO / "config", cfg_dir)
    s = load_config(cfg_dir)
    for d in ("inbox", "library", "review", "processed", "logs"):
        (tmp / d).mkdir()
        setattr(s.paths, d, tmp / d)
    s.paths.db = tmp / "library" / "docusort.db"
    s.ai.provider = "bridge"
    cache = Path(os.environ["BENCH_SEED_DB"]) if os.environ.get("BENCH_SEED_DB") else None
    if cache and cache.exists():            # seeding 5 000 rows takes ~1 min: reuse
        shutil.copy(cache, s.paths.db)
        db = Database(s.paths.db)
    else:
        db = Database(s.paths.db)
        db.user_create("demo", auth.hash_password("Demo-Passwort-123!"), "admin")
        seed(db, n)
        if cache:
            db._conn.execute("PRAGMA wal_checkpoint(FULL)")
            shutil.copy(s.paths.db, cache)
    from docusort.web.app import create_app
    app = create_app(s, db)
    with socket.socket() as k:
        k.bind(("127.0.0.1", 0)); port = k.getsockname()[1]
    srv = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    threading.Thread(target=srv.run, daemon=True).start()
    while not srv.started:
        time.sleep(0.1)
    return srv, f"http://127.0.0.1:{port}"


def med(v):
    return round(statistics.median(v), 1)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--docs", type=int, default=5000)
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--json")
    a = ap.parse_args()
    from playwright.sync_api import sync_playwright
    tmp = Path(tempfile.mkdtemp(prefix="ds-bench-"))
    srv, base = start(tmp, a.docs)
    out: dict = {"docs": a.docs, "runs": a.runs}
    try:
        with sync_playwright() as p:
            engine = "webkit"
            try:
                br = p.webkit.launch()
            except Exception:
                engine = "chromium"; br = p.chromium.launch()
            out["engine"] = engine
            dev = p.devices["iPhone 13"] if "iPhone 13" in p.devices else {}
            dev = {**dev, "viewport": {"width": 390, "height": 844}}

            state = None

            def ctx(throttle: bool):
                c = br.new_context(**dev, locale="de-DE", storage_state=state)
                if throttle:
                    def slow(route):
                        r = route.fetch(timeout=0)
                        body = r.body()
                        time.sleep(RTT_S + len(body) / BYTES_PER_S)
                        route.fulfill(response=r, body=body)
                    c.route("**/*", slow)
                return c

            def login(pg):
                pg.goto(base + "/login")
                pg.fill("input[name=username]", "demo"); pg.fill("input[name=password]", "Demo-Passwort-123!")
                pg.press("input[name=password]", "Enter"); pg.wait_for_url(lambda u: "/login" not in u)

            # server side, unthrottled
            c = ctx(False); pg = c.new_page(); login(pg)
            state = c.storage_state()
            for name, url in (("list", "/library"), ("search", "/library?partial=1&q=Rechnung")):
                ttfb, size = [], 0
                for _ in range(a.runs):
                    ck = "; ".join(f"{k['name']}={k['value']}" for k in c.cookies())
                    t = time.perf_counter()
                    b = urllib.request.urlopen(urllib.request.Request(base + url, headers={"Cookie": ck, "Accept-Encoding": "gzip"})).read()
                    ttfb.append((time.perf_counter() - t) * 1000); size = len(b)
                out[f"server_{name}_ms"] = med(ttfb); out[f"server_{name}_bytes"] = size
            c.close()

            lst, srch = [], []
            for _ in range(a.runs):
                c = ctx(True); pg = c.new_page(); pg.set_default_timeout(180000)
                t = time.perf_counter()
                pg.goto(base + "/library"); pg.wait_for_selector("#grid a[href^='/document/']")
                pg.wait_for_load_state("load")
                lst.append((time.perf_counter() - t) * 1000)
                t = time.perf_counter()
                with pg.expect_response(lambda r: "partial=1" in r.url and "q=Rechnung" in r.url, timeout=180000):
                    pg.locator("input[name=q]").press_sequentially("Rechnung")
                pg.wait_for_function("document.querySelector('#grid a[href^=\"/document/\"]')")
                srch.append((time.perf_counter() - t) * 1000)
                c.unroute_all(behavior="ignoreErrors")
                c.close()
            out["throttled_list_ms"] = med(lst); out["throttled_search_ms"] = med(srch)
            br.close()
    finally:
        srv.should_exit = True
        shutil.rmtree(tmp, ignore_errors=True)
    print(json.dumps(out, indent=1))
    if a.json:
        Path(a.json).write_text(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
