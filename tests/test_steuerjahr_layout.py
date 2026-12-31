"""Browser test for /steuerjahr at 390 and 1440 px: 44 px check targets, nothing
sticks out of its card, no sideways scrolling, no word broken in the middle,
no last line of 1-3 characters (the layout checker's three word rules)."""
from __future__ import annotations

import shutil
import socket
import threading
import time
from pathlib import Path

import pytest

pytest.importorskip("fastapi")
sync_api = pytest.importorskip("playwright.sync_api")
import uvicorn  # noqa: E402

from docusort import auth  # noqa: E402
from docusort.config import load_config  # noqa: E402
from docusort.db import Database, DocumentRecord  # noqa: E402

REPO_CONFIG = Path(__file__).resolve().parent.parent / "config"
SRC = {123456.78: 'Rechnungsbetrag 123.456,78 €'}
ROWS = [
    ("Tax", "Einkommensteuerbescheid 2025", "Finanzamt Beispielstadt", None),
    ("Health", "Zahnarztrechnung Kieferorthopädie Behandlungsabschnitt 3",
     "Dr. med. dent. Beispiel Gemeinschaftspraxis", 412.5),
    ("Insurance", "Standmitteilung Rentenversicherung", "Beispiel Leben AG", 123456.78),
    ("Health", "Brillenrechnung", "Optik am Markt", 189.0),
    ("Insurance", "Beitragsrechnung Haftpflicht",
     "Sparkassen-Versicherung Sachsen Allgemeine Versicherung AG", 96.4),
]

# Lines per text element, from the client rects of its text; returns problems.
MESSEN = """() => {
  const probleme = [];
  const doc = document.documentElement;
  if (doc.scrollWidth > window.innerWidth) probleme.push('quer: ' + doc.scrollWidth);
  for (const l of document.querySelectorAll('.tax-cb')) {
    const b = l.getBoundingClientRect();
    if (b.width < 43.5 || b.height < 43.5) probleme.push('kaestchen ' + b.width + 'x' + b.height);
  }
  const sum = document.querySelector('.tax-sum');
  if (sum) {
    const n = sum.querySelector('.tax-sum-n'), sb = sum.getBoundingClientRect();
    if (n.scrollWidth > n.clientWidth + 1 || n.getBoundingClientRect().right > sb.right - 8)
      probleme.push('summe ragt raus: ' + n.textContent);
  }
  const rechts = [...document.querySelectorAll('.tax-gh button')].map(b => {
    const k = b.closest('section.card').getBoundingClientRect(), r = b.getBoundingClientRect();
    return Math.round(k.right - r.right);
  });
  if (new Set(rechts).size > 1) probleme.push('knopf ungleich weit rechts: ' + rechts);
  for (const b of document.querySelectorAll('.tax-gh button')) {
    const h = b.closest('.tax-gh').querySelector('h2').getBoundingClientRect(), r = b.getBoundingClientRect();
    if (Math.abs((h.top + h.bottom) / 2 - (r.top + r.bottom) / 2) > 30) probleme.push('knopf nicht neben dem Namen');
  }
  for (const li of document.querySelectorAll('section.card li')) {
    const c = li.closest('section.card').getBoundingClientRect();
    for (const k of li.querySelectorAll('*')) {
      const r = k.getBoundingClientRect();
      if (r.width && (r.right > c.right + 0.5 || r.left < c.left - 0.5)) probleme.push('ragt raus: ' + k.className);
    }
  }
  for (const el of document.querySelectorAll('.tax-subj, .tax-meta')) {
    const text = el.textContent.replace(/\\s+/g, ' ').trim();
    const breit = el.getBoundingClientRect().width;
    const w = document.createElement('span');
    w.style.cssText = 'position:absolute;visibility:hidden;white-space:nowrap;font:' + getComputedStyle(el).font;
    document.body.appendChild(w);
    let max = 0, lang = '';
    for (const wort of text.split(' ')) { w.textContent = wort; const x = w.getBoundingClientRect().width; if (x > max) { max = x; lang = wort; } }
    w.remove();
    if (max > breit + 1) probleme.push('block_schmaler_als_wort: ' + lang);
    const walker = document.createTreeWalker(el, NodeFilter.SHOW_TEXT);
    const zeilen = new Map();
    for (let n; (n = walker.nextNode());) {
      for (let i = 0; i < n.data.length; i++) {
        const rg = document.createRange(); rg.setStart(n, i); rg.setEnd(n, i + 1);
        const rc = rg.getClientRects()[0]; if (!rc || !n.data[i].trim()) continue;
        const y = Math.round(rc.top);
        zeilen.set(y, (zeilen.get(y) || '') + n.data[i]);
      }
    }
    const z = [...zeilen.entries()].sort((a, b) => a[0] - b[0]).map(e => e[1]);
    if (z.length > 1 && z[z.length - 1].length <= 3) probleme.push('zeile_zu_kurz: ' + z[z.length - 1]);
    for (let i = 0; i + 1 < z.length; i++) {
      if (!/[\\s\\-\\/]$/.test(z[i]) && text.includes(z[i] + z[i + 1]) && !text.includes(z[i] + ' ' + z[i + 1]) && !text.includes(z[i] + '-' + z[i + 1]))
        probleme.push('wort_gebrochen: ' + z[i] + '|' + z[i + 1]);
    }
  }
  return probleme;
}"""


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("steuerbrowser")
    shutil.copytree(REPO_CONFIG, tmp / "config")
    s = load_config(tmp / "config")
    for n in ("inbox", "library", "review", "processed", "logs"):
        (tmp / n).mkdir()
        setattr(s.paths, n, tmp / n)
    s.paths.db = tmp / "library" / "docusort.db"
    s.ai.provider = "bridge"
    db = Database(s.paths.db)
    db.user_create("demo", auth.hash_password("Demo-Passwort-123!"), "admin")
    for i, (cat, subj, sender, betrag) in enumerate(ROWS):
        rid = db.insert_document(DocumentRecord(
            filename=f"d{i}.pdf", original_name=f"d{i}.pdf", category=cat,
            doc_date=f"2026-0{i + 1}-10", sender=sender, subject=subj, confidence=0.5,
            reasoning="t", library_path="", processed_path="", file_size=1, page_count=1,
            ocr_used=False, model="t", input_tokens=0, output_tokens=0, cost_usd=0.0,
            status="filed", content_hash=f"h{i}"))
        if betrag is not None:
            with db._lock:
                db._conn.execute("UPDATE documents SET due_amount=?, due_amount_src=? WHERE id=?",
                                 (betrag, SRC.get(betrag, ""), rid))
                db._conn.commit()
    from docusort.web.app import create_app
    app = create_app(s, db)
    with socket.socket() as k:
        k.bind(("127.0.0.1", 0)); port = k.getsockname()[1]
    srv = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    t = threading.Thread(target=srv.run, daemon=True); t.start()
    for _ in range(100):
        if srv.started:
            break
        time.sleep(0.1)
    yield f"http://127.0.0.1:{port}"
    srv.should_exit = True; t.join(5)


@pytest.mark.parametrize("breite", [390, 1440])
def test_steuerjahr_layout(server, breite):
    with sync_api.sync_playwright() as p:
        br = p.chromium.launch()
        ctx = br.new_context(viewport={"width": breite, "height": 900},
                             has_touch=breite < 500, is_mobile=breite < 500)
        pg = ctx.new_page()
        pg.goto(server + "/login")
        pg.fill("input[name=username]", "demo"); pg.fill("input[name=password]", "Demo-Passwort-123!")
        pg.click("button[type=submit]"); pg.wait_for_load_state("networkidle")
        pg.goto(server + "/steuerjahr")
        pg.wait_for_selector("section.card h2")
        pg.wait_for_timeout(500)
        probleme = pg.evaluate(MESSEN)
        # the three category names are all there and not cut off
        namen = pg.eval_on_selector_all("section.card h2", "e => e.map(x => [x.textContent, x.scrollWidth, x.clientWidth])")
        br.close()
    assert len(namen) == 3 and all(sw <= cw + 1 for _, sw, cw in namen)
    assert probleme == []
