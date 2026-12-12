"""The library search hint must fit a 390 px phone field (measured: 36 characters
fit; longer texts were cut in French, Spanish and Italian)."""
import json
from pathlib import Path

LOCALES = Path(__file__).resolve().parent.parent / "docusort" / "locales"


def test_library_search_placeholder_short_in_every_language():
    for code in ("de", "en", "fr", "es", "it"):
        data = json.loads((LOCALES / f"{code}.json").read_text(encoding="utf-8"))
        text = data["library.search_placeholder"]
        assert len(text) <= 36, (code, len(text))
