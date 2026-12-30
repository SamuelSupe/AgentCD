"""Check a static build without starting a server or fetching external URLs."""

import json
import sys
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urljoin, urlsplit


DIST = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path(__file__).resolve().parents[1] / "dist"


class Page(HTMLParser):
    def __init__(self, path, errors):
        super().__init__()
        self.ids = set()
        self.lang = None
        self.switch = None
        self.headings = {}
        self.links = []
        self.h1 = 0
        self.title = ""
        self.in_title = False
        self.path = path
        self.errors = errors
        self.feed(path.read_text(encoding="utf-8"))
        self.close()
        if self.h1 != 1 or not self.title.strip():
            errors.append(f"{path.relative_to(DIST)}: expected one h1 and a nonempty title")

    def handle_starttag(self, tag, attrs):
        attr = dict(attrs)
        if tag == "html":
            self.lang = attr.get("lang")
        if tag in ("h2", "h3") and attr.get("id"):
            self.headings[attr["id"]] = attr.get("data-alternate", attr["id"])
        if tag == "a" and attr.get("hreflang"):
            self.switch = (attr["hreflang"], attr.get("href"))
        if tag == "h1":
            self.h1 += 1
        if tag == "title":
            self.in_title = True
        for key, value in attrs:
            if key == "id":
                if value in self.ids:
                    self.errors.append(f"{self.path.relative_to(DIST)}:{self.getpos()[0]}: duplicate id {value!r}")
                self.ids.add(value)
            elif key in ("href", "src", "poster", "data-evidence-href") and value:
                self.links.append((self.getpos()[0], value, attr.get("hreflang")))

    def handle_data(self, data):
        if self.in_title:
            self.title += data

    def handle_endtag(self, tag):
        if tag == "title":
            self.in_title = False


def main():
    errors = []
    pages = {path: Page(path, errors) for path in sorted(DIST.rglob("*.html"))}
    if DIST / "index.html" not in pages:
        errors.append("Missing dist/index.html")

    def check(source, line, url, lang, *, search=False):
        target = urlsplit(urljoin("/" + source.relative_to(DIST).as_posix(), url))
        if target.scheme or target.netloc:
            if not search:
                return
        else:
            path = (DIST / unquote(target.path).lstrip("/")).resolve()
            if path.is_dir():
                path /= "index.html"
            if path.is_relative_to(DIST) and path.is_file():
                if path in pages:
                    if pages[path].lang != lang:
                        errors.append(f"{source.relative_to(DIST)}:{line}: expected {lang} target for {url!r}")
                    if not target.fragment or unquote(target.fragment) in pages[path].ids:
                        return
                elif not search:
                    return
        errors.append(f"{source.relative_to(DIST)}:{line}: invalid target {url!r}")

    for path, page in pages.items():
        relative = path.relative_to(DIST).as_posix()
        en = not relative.startswith("zh/")
        lang = "en" if en else "zh-CN"
        counterpart = "zh/" + relative if en else relative[3:]
        switch = ("zh-CN" if en else "en", "/" + counterpart.removesuffix("index.html"))
        if page.switch:
            language, href = page.switch
            page.switch = (language, urljoin("/" + relative, href))
        if page.lang != lang or page.switch != switch:
            errors.append(f"{relative}: expected {lang} page with language link {switch}")
        other = pages.get(DIST / counterpart)
        if not other:
            errors.append(f"{relative}: missing {counterpart}")
        else:
            for anchor, translated in page.headings.items():
                if other.headings.get(translated) != anchor:
                    errors.append(f"{relative}: missing equivalent section for #{anchor}")
        for line, url, hreflang in page.links:
            if url.startswith("/"):
                errors.append(f"{relative}:{line}: absolute path breaks subdirectory hosting: {url!r}")
            check(path, line, url, hreflang or lang)

    urls = 0
    for prefix, lang in (("", "en"), ("zh", "zh-CN")):
        index = DIST / prefix / "search.json"
        entries = json.loads(index.read_text(encoding="utf-8")) if index.is_file() else None
        if not isinstance(entries, list) or not entries:
            errors.append(f"Expected a nonempty array in {index.relative_to(DIST)}")
            continue
        urls += len(entries)
        for i, entry in enumerate(entries):
            url = entry.get("url") if isinstance(entry, dict) else None
            if isinstance(url, str) and url.strip():
                check(index, i, url, lang, search=True)
            else:
                errors.append(f"{index.relative_to(DIST)}:{i}: missing URL")

    if errors:
        raise SystemExit("\n".join(errors))
    print(f"Checked {len(pages)} pages, {sum(len(p.links) for p in pages.values())} references and {urls} search URLs.")


if __name__ == "__main__":
    main()
