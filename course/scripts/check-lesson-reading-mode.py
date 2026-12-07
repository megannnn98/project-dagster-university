"""Check reading modes for all Dagster University lesson pages."""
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
sources = Path(__file__).resolve().parents[1] / "pages"
courses = ["dagster-essentials", "dagster-etl", "dagster-dbt", "dagster-testing", "ai-driven-data-engineering"]
for lesson in (p for course in courses for p in (sources / course).rglob("*.md")):
    assert re.search(r"(?m)^readingMode: true$", lesson.read_text(encoding="utf-8")), f"Missing beginner mode: {lesson}"

expected_paths = set()
total = 0
for source in sources.rglob("*.md"):
    content = source.read_text(encoding="utf-8")
    if not re.search(r"(?m)^readingMode: true$", content):
        continue
    expected = re.findall(r'{% reading(?:_section)? mode="(original|simple)" %}', content)
    assert expected and expected == ["original", "simple"] * (len(expected) // 2), source
    path = root / source.relative_to(sources).with_suffix("") / "index.html"
    expected_paths.add(path)
    markup = read_markup(path)
    assert markup.versions == expected, (path, Counter(markup.versions))
    assert markup.modes == ["original"], path
    assert markup.buttons == ["true", "false"], path
    total += len(expected) // 2
for path in root.rglob("*.html"):
    if path not in expected_paths:
        markup = read_markup(path)
        assert not markup.versions and not markup.modes, path
assert total > 0
print(f"Verified {total} reading pairs on {len(expected_paths)} pages.")
