"""Coletor INLABS oficial: download autenticado do ZIP/XML, sem persistir credenciais.
Protocolo: https://github.com/Imprensa-Nacional/inlabs/tree/master/public/python
"""
import html
import io
import os
import re
import zipfile
import xml.etree.ElementTree as ET
from urllib.parse import urlparse

import requests

BASE = "https://inlabs.in.gov.br"
MAX_ZIP = 80 * 1024 * 1024
MAX_XML = 200 * 1024 * 1024


class ErroInlabs(RuntimeError):
    pass


def limpar(value):
    return " ".join(html.unescape(re.sub(r"<[^>]*>", " ", value or "")).split())


def link_oficial(value):
    # O XML contém pdfPage: link para a página da edição, não para um artigo individual.
    try:
        u = urlparse(value or "")
        if u.scheme in ("http", "https") and u.hostname in (
            "pesquisa.in.gov.br", "www.in.gov.br", "in.gov.br", "imprensa.in.gov.br"
        ) and not u.username and not u.password:
            return value
    except ValueError:
        pass
    return ""


def ler_zip(raw, data, secao):
    if len(raw) > MAX_ZIP:
        raise ErroInlabs("ZIP excede limite")
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as z:
            membros = [m for m in z.infolist() if m.filename.lower().endswith(".xml")]
            if not membros or sum(m.file_size for m in membros) > MAX_XML:
                raise ErroInlabs("ZIP sem XML ou acima do limite")
            rows = []
            for m in membros:
                xml = z.read(m)
                if re.search(br"<!\s*(DOCTYPE|ENTITY)\b", xml, re.I):
                    raise ErroInlabs("XML com declaração externa não aceito")
                root = ET.fromstring(xml)
                for art in root.iter("article"):
                    a = art.attrib
                    if a.get("pubDate") != data.strftime("%d/%m/%Y") or a.get("pubName", "").upper() != secao.upper():
                        raise ErroInlabs("Data/seção divergente no XML")
                    titulo = limpar(art.findtext(".//Identifica")) or limpar(a.get("name")) or limpar(a.get("artType"))
                    corpo = limpar(art.findtext(".//Texto"))
                    ementa = limpar(art.findtext(".//Ementa"))
                    if not titulo and not corpo:
                        continue
                    rows.append({
                        "Data": a.get("pubDate", ""), "Seção": "DOU " + secao[2] + (" Extra" if secao.endswith("e") else ""),
                        "Órgão": limpar(a.get("artCategory")), "Tipo": limpar(a.get("artType")),
                        "Título": titulo, "Ementa/Resumo": (ementa + " " + corpo).strip()[:100000],
                        "Link": link_oficial(a.get("pdfPage")), "Página": a.get("numberPage", ""),
                        "Edição": a.get("editionNumber", ""),
                        "ID matéria": a.get("id") or m.filename,
                    })
            if not rows:
                raise ErroInlabs("Nenhuma matéria reconhecida no XML")
            return rows
    except (zipfile.BadZipFile, ET.ParseError, OSError, RuntimeError, ValueError) as e:
        if isinstance(e, ErroInlabs):
            raise
        raise ErroInlabs("ZIP/XML inválido") from None


class Cliente:
    def __init__(self, email=None, senha=None, session=None):
        self.email = email or os.getenv("INLABS_EMAIL", "")
        self.senha = senha or os.getenv("INLABS_PASSWORD", "")
        self.session = session or requests.Session()

    def login(self):
        if not self.email or not self.senha:
            raise ErroInlabs("Credenciais INLABS ausentes")
        try:
            r = self.session.post(BASE + "/logar.php",
                                  data={"email": self.email, "password": self.senha},
                                  timeout=30, allow_redirects=False)
            if r.status_code not in (200, 302, 303) or not self.session.cookies.get("inlabs_session_cookie"):
                raise ErroInlabs(f"Login INLABS recusado (HTTP {r.status_code} ou sem cookie)")
        except requests.RequestException:
            raise ErroInlabs("Falha de rede no login INLABS") from None

    def baixar(self, data, secao):
        dia = data.isoformat()
        try:
            with self.session.get(BASE + "/index.php",
                                  params={"p": dia, "dl": f"{dia}-{secao.upper()}.zip"},
                                  headers={"origem": "736372697074"},
                                  timeout=45, stream=True, allow_redirects=False) as r:
                if r.status_code != 200:
                    raise ErroInlabs(f"Download INLABS HTTP {r.status_code}")
                buf = bytearray()
                for bloco in r.iter_content(65536):
                    buf.extend(bloco)
                    if len(buf) > MAX_ZIP:
                        raise ErroInlabs("ZIP excede limite")
            return ler_zip(bytes(buf), data, secao)
        except requests.RequestException:
            raise ErroInlabs("Falha de rede no download INLABS") from None
