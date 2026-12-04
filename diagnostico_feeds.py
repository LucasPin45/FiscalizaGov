"""Diagnóstico pontual dos feeds que falham no clipping (MPF, G1, Folha). Só lê páginas públicas e imprime amostras curtas."""
import re
import requests
import xml.etree.ElementTree as ET

UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"}


def get(url, **kw):
    try:
        return requests.get(url, headers=UA, timeout=(6, 20), allow_redirects=kw.pop("redir", False))
    except requests.RequestException as e:
        print(f"ERRO {url} {type(e).__name__}")


for nome, url in (("G1", "https://g1.globo.com/rss/g1/politica/"), ("Folha", "https://feeds.folha.uol.com.br/poder/rss091.xml")):
    r = get(url)
    raiz = ET.fromstring(r.content)
    itens = [n for n in raiz.iter() if n.tag.split("}")[-1] == "item"]
    print(f"## {nome}: tags do 1º item =", [c.tag for c in itens[0]])
    for c in itens[0]:
        t = c.tag.split("}")[-1]
        if t in ("pubDate", "updated", "date", "published", "link", "guid", "lastBuildDate"):
            print("   ", c.tag, "=", (c.text or "")[:200])

paginas = ["https://www.mpf.mp.br/", "https://www.mpf.mp.br/sala-de-imprensa", "https://www.mpf.mp.br/sala-de-imprensa/noticias",
           "https://www.mpf.mp.br/mpf/mpf-na-midia", "https://www.mpf.mp.br/servicos/rss"]
for u in paginas:
    r = get(u, redir=True)
    if r is None:
        continue
    print(f"## MPF {u} -> HTTP {r.status_code} final={r.url} bytes={len(r.content)}")
    achados = set(re.findall(r'["\'(]([^"\'()\s]*(?:rss|feed|atom|\.xml)[^"\'()\s]*)["\']', r.text, re.I))
    for a in sorted(achados)[:15]:
        print("    ref:", a[:160])

for u in ["https://www.mpf.mp.br/rss.xml", "https://www.mpf.mp.br/feed", "https://www.mpf.mp.br/sala-de-imprensa/noticias/rss",
          "https://www.mpf.mp.br/sala-de-imprensa/noticias/feed", "https://www.mpf.mp.br/sala-de-imprensa/noticias/RSS",
          "https://www.mpf.mp.br/@@search_rss?sort_on=Date", "https://www.mpf.mp.br/sitemap.xml", "https://www.mpf.mp.br/news-sitemap.xml",
          "https://www.mpf.mp.br/api/noticias", "https://www.mpf.mp.br/robots.txt"]:
    r = get(u)
    if r is not None:
        print(f"## MPF {u} -> HTTP {r.status_code} tipo={r.headers.get('content-type')} bytes={len(r.content)}")
        if r.status_code == 200 and "html" not in (r.headers.get("content-type") or ""):
            print("    ", re.sub(r"\s+", " ", r.text[:300]))
