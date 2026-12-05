"""Check the generated reading-mode experiment without a browser dependency."""
from collections import Counter
from html.parser import HTMLParser
from pathlib import Path
import re
import sys


class ReadingMarkup(HTMLParser):
    def __init__(self):
        super().__init__()
        self.versions = []
        self.modes = []
        self.buttons = []

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if "data-reading-version" in attrs:
            self.versions.append(attrs["data-reading-version"])
        if "data-reading-mode" in attrs:
            self.modes.append(attrs["data-reading-mode"])
        if tag == "button" and "aria-pressed" in attrs:
            self.buttons.append(attrs["aria-pressed"])


def read_markup(path):
    parser = ReadingMarkup()
    parser.feed(path.read_text(encoding="utf-8"))
    return parser


root = Path(sys.argv[1])
source = Path(__file__).resolve().parents[1] / "pages/dagster-essentials/lesson-6.md"
expected = len(re.findall(r'{% reading mode="original" %}', source.read_text(encoding="utf-8")))
assert expected > 0, "No reading pairs in source"
lesson = read_markup(root / "dagster-essentials/lesson-6/index.html")
assert lesson.versions == ["original", "simple"] * expected, Counter(lesson.versions)
assert lesson.modes == ["original"], lesson.modes
assert lesson.buttons == ["true", "false"], lesson.buttons

for path in root.rglob("*.html"):
    if path == root / "dagster-essentials/lesson-6/index.html":
        continue
    markup = read_markup(path)
    assert not markup.versions and not markup.modes, path

print(f"Verified {expected} paired passages, default original mode, and isolation to lesson 6.")
