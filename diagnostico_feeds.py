"""Diagnóstico pontual dos feeds que falham no clipping (MPF, G1, Folha). Só lê páginas públicas e imprime amostras curtas."""
import re
import requests
import xml.etree.ElementTree as ET

import noticias

UAS = {"producao": "FiscalizaGov/2.0 RSS",
       "navegador": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"}
ALVOS = [f for f in noticias.FONTES if f[0].startswith(("MPF", "G1", "Folha"))]
EXTRA = [("MPF — alternativa 1", "MPF", "mpf.mp.br", "https://www.mpf.mp.br/rss"),
         ("MPF — alternativa 2", "MPF", "mpf.mp.br", "https://www.mpf.mp.br/@@rss"),
         ("MPF — alternativa 3", "MPF", "mpf.mp.br", "https://www.mpf.mp.br/search_rss?sort_on=Date&sort_order=reverse"),
         ("MPF — alternativa 4", "MPF", "mpf.mp.br", "https://www.mpf.mp.br/sala-de-imprensa/noticias/RSS"),
         ("G1 — alternativa", "Imprensa", "globo.com", "https://g1.globo.com/rss/g1/"),
         ("Folha — alternativa", "Imprensa", "folha.uol.com.br", "https://feeds.folha.uol.com.br/poder/rss091.xml")]


def amostra(raw):
    t = raw[:350].decode("utf-8", "replace")
    return re.sub(r"\s+", " ", t)


for nome, cat, dom, url in ALVOS + EXTRA:
    for rotulo, ua in UAS.items():
        try:
            r = requests.get(url, headers={"User-Agent": ua, "Accept": "application/rss+xml, application/xml, text/xml"},
                             timeout=(6, 20), allow_redirects=False)
        except requests.RequestException as e:
            print(f"[{nome}|{rotulo}] erro de rede {type(e).__name__}")
            continue
        print(f"[{nome}|{rotulo}] HTTP {r.status_code} tipo={r.headers.get('content-type')} bytes={len(r.content)} location={r.headers.get('location')}")
        print("   corpo:", amostra(r.content))
        if r.status_code == 200 and ("G1" in nome or "Folha" in nome):
            try:
                raiz = ET.fromstring(r.content)
                itens = [n for n in raiz.iter() if n.tag.split("}")[-1] in ("item", "entry")]
                print(f"   itens={len(itens)}")
                for n in itens[:2]:
                    print("   campos:", [(c.tag.split('}')[-1], (c.text or '')[:60].strip(), dict(c.attrib)) for c in n][:12])
            except ET.ParseError as e:
                print("   XML inválido:", e)
