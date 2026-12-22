"""Coletor INLABS oficial: download autenticado do ZIP/XML, sem persistir credenciais.
Protocolo: https://github.com/Imprensa-Nacional/inlabs/tree/master/public/python
"""
import html
from html.parser import HTMLParser
import io
import os
import re
import time
import zipfile
import xml.etree.ElementTree as ET
from urllib.parse import urlparse, parse_qs

import requests

BASE = "https://inlabs.in.gov.br"
MAX_ZIP = 80 * 1024 * 1024
MAX_XML = 200 * 1024 * 1024


class ErroInlabs(RuntimeError):
    pass


class ArquivoAusente(ErroInlabs):
    pass


class ListaArquivos(HTMLParser):
    def __init__(self):
        super().__init__()
        self.nomes = set()

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            href = dict(attrs).get("href", "")
            try:
                self.nomes.update(parse_qs(urlparse(href).query).get("dl", []))
            except ValueError:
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
        self.listagens = {}

    def login(self, tentativas=3, espera=3.0):
        """Login com novas tentativas: o INLABS recusa ou fica sem cookie de forma intermitente (visto nos runs de dez/2026)."""
        if not self.email or not self.senha:
            raise ErroInlabs("Credenciais INLABS ausentes")
        ultimo = "Login INLABS recusado"
        for i in range(max(1, tentativas)):
            if i:
                time.sleep(espera * i)
            try:
                r = self.session.post(BASE + "/logar.php",
                                      data={"email": self.email, "password": self.senha},
                                      headers={"Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"},
                                      timeout=30, allow_redirects=False)
                if r.status_code in (200, 302, 303) and self.session.cookies.get("inlabs_session_cookie"):
                    return
                ultimo = f"Login INLABS recusado (HTTP {r.status_code} ou sem cookie)"
            except requests.RequestException:
                ultimo = "Falha de rede no login INLABS"
        raise ErroInlabs(ultimo)

    def arquivos(self, data):
        dia = data.isoformat()
        if dia in self.listagens:
            return self.listagens[dia]
        try:
            r = self.session.get(BASE + "/index.php", params={"p": dia}, timeout=30)
            if r.status_code != 200:
                raise ErroInlabs("Listagem INLABS indisponível")
            parser = ListaArquivos()
            parser.feed(r.text)
            nomes = {n for n in parser.nomes if n.startswith(dia + "-") and n.lower().endswith(".zip")}
            if not nomes:
                raise ErroInlabs("Listagem XML não confirmada")
            self.listagens[dia] = nomes
            return nomes
        except requests.RequestException:
            raise ErroInlabs("Falha de rede na listagem INLABS") from None

    def baixar(self, data, secao):
        dia = data.isoformat()
        nome = f"{dia}-{secao.upper()}.zip"
        if secao.lower().endswith("e"):
            try:
                nomes = self.arquivos(data)
            except ErroInlabs:
                nomes = None
            if nomes is not None and nome not in nomes:
                raise ArquivoAusente("Edição extra não consta na listagem XML consultada")
        relogou = False
        while True:
            try:
                with self.session.get(BASE + "/index.php",
                                      params={"p": dia, "dl": f"{dia}-{secao.upper()}.zip"},
                                      headers={"origem": "736372697074"},
                                      timeout=45, stream=True, allow_redirects=False) as r:
                    if r.status_code in (301, 302, 303, 401, 403) and not relogou:
                        relogou = True   # sessão perdida (redirecionamento ao login): entra de novo uma vez
                    elif r.status_code != 200:
                        raise ErroInlabs(f"Download INLABS HTTP {r.status_code}")
                    else:
                        buf = bytearray()
                        for bloco in r.iter_content(65536):
                            buf.extend(bloco)
                            if len(buf) > MAX_ZIP:
                                raise ErroInlabs("ZIP excede limite")
                        return ler_zip(bytes(buf), data, secao)
            except requests.RequestException:
                raise ErroInlabs("Falha de rede no download INLABS") from None
            self.login(tentativas=2, espera=2.0)
