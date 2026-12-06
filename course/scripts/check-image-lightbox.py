"""Verify that all exported lesson illustrations are zoomable without breaking URLs."""
from html.parser import HTMLParser
from pathlib import Path
import sys


class ImageMarkup(HTMLParser):
    def __init__(self):
        super().__init__()
        self.main = False
        self.anchor = None
        self.images = 0
        self.dialogs = 0
        self.errors = []

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "main":
            self.main = True
        if tag == "a":
            self.anchor = attrs
        if tag == "img" and self.main:
            self.images += 1
            if not self.anchor or self.anchor.get("data-image-zoom") != "true":
                self.errors.append(f"Missing zoom link for {attrs.get('src')}")
            elif self.anchor.get("href") != attrs.get("src"):
                self.errors.append(f"Zoom URL differs from image URL: {attrs.get('src')}")
            elif not self.anchor.get("aria-label"):
                self.errors.append("Zoom link has no accessible name")
        if tag == "dialog" and attrs.get("class") == "image-lightbox":
            self.dialogs += 1
            if not attrs.get("aria-label") or "open" in attrs:
                self.errors.append("Invalid initial dialog state")

    def handle_endtag(self, tag):
        if tag == "main":
            self.main = False
        if tag == "a":
            self.anchor = None


root = Path(sys.argv[1])
count = 0
for path in root.rglob("*.html"):
    parser = ImageMarkup()
    parser.feed(path.read_text(encoding="utf-8"))
    if parser.images:
        assert parser.dialogs == 1, f"{path}: missing or duplicate image dialog"
        assert not parser.errors, f"{path}: {parser.errors}"
        count += parser.images
assert count > 0, "No images found"
print(f"Verified zoom links for {count} exported illustrations.")
