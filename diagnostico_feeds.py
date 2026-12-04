"""Diagnóstico pontual do MPF: robots.txt e sitemaps públicos (respeita o robots; não usa /++api++)."""
import re
import requests

UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"}


def get(url):
    try:
        return requests.get(url, headers=UA, timeout=(6, 30))
    except requests.RequestException as e:
        print("ERRO", url, type(e).__name__)


r = get("https://www.mpf.mp.br/robots.txt")
print("## robots"); print(r.text[:1500])
r = get("https://www.mpf.mp.br/sitemap-index.xml")
print("## sitemap-index HTTP", r.status_code, len(r.content))
print(r.text[:1500])
filhos = re.findall(r"<loc>([^<]+)</loc>", r.text)
for u in filhos[:6]:
    s = get(u)
    if s is None:
        continue
    print(f"## {u} HTTP {s.status_code} bytes={len(s.content)}")
    locs = re.findall(r"<url>\s*<loc>([^<]+)</loc>(?:\s*<lastmod>([^<]+)</lastmod>)?", s.text)
    print("   urls:", len(locs))
    rec = sorted([x for x in locs if x[1]], key=lambda x: x[1], reverse=True)[:6]
    for loc, lm in rec:
        print("   ", lm, loc[:150])
    print("   com 'noticia' na url:", sum("noticia" in l[0] for l in locs))
