"""Clipping de fontes públicas, sem acesso a páginas restritas nem leitura integral presumida."""
import datetime as dt
from concurrent.futures import ThreadPoolExecutor
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
import re
import unicodedata
from urllib.parse import urlparse, urlsplit, urlunsplit, parse_qsl, urlencode
import xml.etree.ElementTree as ET
from zoneinfo import ZoneInfo

import requests

BR = ZoneInfo("America/Sao_Paulo")
MAX_FEED = 3 * 1024 * 1024
# Candidatos documentados; o diagnóstico verifica se cada endereço entrega RSS/Atom.
FONTES = [
    ("MPF — investigação", "MPF", "mpf.mp.br", "https://www.mpf.mp.br/search_rss?Subject=Investiga%C3%A7%C3%A3o&sort_on=Date&sort_order=reverse"),
    ("MPF — ação civil pública", "MPF", "mpf.mp.br", "https://www.mpf.mp.br/search_rss?Subject=A%C3%A7%C3%A3o+Civil+P%C3%BAblica&sort_on=Date&sort_order=reverse"),
    ("Agência Brasil — política", "Imprensa pública", "ebc.com.br", "https://agenciabrasil.ebc.com.br/rss/politica/feed.xml"),
    ("Agência Brasil — economia", "Imprensa pública", "ebc.com.br", "https://agenciabrasil.ebc.com.br/rss/economia/feed.xml"),
    ("G1 — política", "Imprensa", "globo.com", "https://g1.globo.com/rss/g1/politica/"),
    ("Folha — Poder", "Imprensa", "folha.uol.com.br", "https://feeds.folha.uol.com.br/poder/rss091.xml"),
    ("CNN Brasil", "Imprensa", "cnnbrasil.com.br", "https://admin.cnnbrasil.com.br/feed/"),
    ("Gazeta do Povo", "Imprensa", "gazetadopovo.com.br", "https://www.gazetadopovo.com.br/feed/rss/ultimas-noticias.xml"),
]


class ErroNoticias(RuntimeError):
    pass


class TextoHTML(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.partes = []
    def handle_data(self, data):
        self.partes.append(data)


def limpar(texto):
    p = TextoHTML()
    p.feed(texto or "")
    return " ".join(" ".join(p.partes).split())


def normalizar(texto):
    return unicodedata.normalize("NFKD", texto).encode("ascii", "ignore").decode().lower()


def _desembrulhar_redirecionador(url):
    """Folha entrega redir.folha.com.br/redir/...*https://www1.folha.uol.com.br/...; usa o endereço final, que passa
    pela mesma checagem de domínio. Qualquer outro link segue intacto."""
    try:
        p = urlsplit(url.strip())
    except ValueError:
        return url
    if p.hostname == "redir.folha.com.br" and "/*" in p.path:
        alvo = url.strip().split("/*", 1)[1]
        if alvo.startswith(("https://", "http://")):
            return alvo
    return url


def link_original(url, dominio):
    url = _desembrulhar_redirecionador(url)
    try:
        p = urlsplit(url.strip())
        host = p.hostname or ""
        if p.scheme not in ("https", "http") or not (host == dominio or host.endswith("." + dominio)) or p.username or p.password or p.port not in (None, 80, 443):
            return ""
        # Elimina apenas parâmetros conhecidos de rastreamento. Não inventa a URL do artigo.
        q = [(k,v) for k,v in parse_qsl(p.query,keep_blank_values=True) if not k.lower().startswith("utm_") and k.lower() not in ("fbclid","gclid")]
        return urlunsplit((p.scheme,p.netloc,p.path,urlencode(q),""))
    except (ValueError, AttributeError):
        return ""


def data_publicacao(valor):
    try:
        d = parsedate_to_datetime(valor)
        # "-0000" é fuso desconhecido na RFC 2822, mas o G1 o usa para UTC (conferido contra a Folha, com -0300).
        # Só esse sufixo explícito é aceito; datas sem nenhum fuso continuam descartadas.
        if d is not None and d.tzinfo is None and valor.strip().endswith("-0000"):
            d = d.replace(tzinfo=dt.timezone.utc)
    except (TypeError, ValueError, OverflowError):
        try:
            d = dt.datetime.fromisoformat(valor.replace("Z","+00:00"))
        except (ValueError, AttributeError, TypeError):
            return None
    if d is None or d.tzinfo is None:
        return None  # não presume fuso
    return d.astimezone(BR)


FISCAL = ("auditoria","irregular","sobrepreco","superfatur","licitac","contrat","dispensa","inexigibil","repasses","convenio","gasto","despesa","publicidade","ressarc","desvio","fraude","improbidade","investig","acao civil","recomendacao","cautelar","dados pessoais","transparencia","saneamento","obra","orcamento","beneficio","tribut","portaria","decreto")
FEDERAL = ("governo federal","uniao","federal","ministerio","ministro","autarquia","inss","receita federal","tcu","cgu","mpf","fundos federais","recursos federais","sus","fnde","dnit","anvisa","bndes","petrobras","santa catarina")


def relevancia(titulo, resumo, categoria):
    base = normalizar(titulo + " " + resumo)
    f = [t for t in FISCAL if t in base]
    g = [t for t in FEDERAL if t in base]
    if not f or not (g or categoria == "MPF"):
        return 0, []
    return min(100, 35 + 5*len(f) + 3*len(g)), f[:6] + g[:3]


def campo(node, nomes):
    for ch in node:
        if ch.tag.split("}")[-1] in nomes:
            if ch.tag.split("}")[-1] == "link" and ch.get("href"):
                if ch.get("rel","alternate") != "alternate":
                    continue
                return ch.get("href")
            return "".join(ch.itertext()).strip()
    return ""


def ler_feed(raw, fonte, inicio, fim):
    nome, categoria, dominio, _ = fonte
    if len(raw) > MAX_FEED or re.search(br"<!\s*(DOCTYPE|ENTITY)\b",raw,re.I):
        raise ErroNoticias("XML inválido ou acima do limite")
    try:
        raiz = ET.fromstring(raw)
    except ET.ParseError:
        raise ErroNoticias("Resposta não é RSS/Atom XML") from None
    if raiz.tag.split("}")[-1].lower() not in ("rss","rdf","feed"):
        raise ErroNoticias("Formato não reconhecido")
    todos = [n for n in raiz.iter() if n.tag.split("}")[-1] in ("item","entry")]
    itens, sem_data, invalidos = [], 0, 0
    for n in todos:
        titulo = limpar(campo(n,("title",)))[:350]
        resumo = limpar(campo(n,("description","summary")))[:650]
        link = link_original(campo(n,("link",)),dominio)
        pub = data_publicacao(campo(n,("pubDate","published","date")))
        if not pub:
            sem_data += 1
            continue
        if not titulo or not link:
            invalidos += 1
            continue
        if not inicio <= pub <= fim:
            continue
        score, termos = relevancia(titulo,resumo,categoria)
        if not score:
            continue
        itens.append({
            "fonte": categoria, "Veículo":nome, "Título":titulo,
            "Data":pub.isoformat(timespec="seconds"), "Tipo de data":"Publicação no feed; data do fato a verificar",
            "Resumo do feed":resumo[:300], "Link":link,
            "Tipo de evidência": ("Comunicado institucional do MPF; alegações e estágio processual a verificar"
                                  if categoria=="MPF" else "Notícia de imprensa; não constitui prova documental por si só"),
            "Score":score,"Motivos":", ".join(termos),
        })
    if todos and sem_data + invalidos == len(todos):
        raise ErroNoticias("Nenhum item com data e link válidos")
    datas = [data_publicacao(campo(n,("pubDate","published","date"))) for n in todos]
    ultima = max((d for d in datas if d),default=None)
    status = f"{nome}: {len(todos)} entradas; {len(itens)} selecionadas; {sem_data} sem data; {invalidos} inválidas"
    if ultima:
        status += f"; mais recente {ultima:%d/%m/%Y %H:%M}"
    if ultima and ultima < inicio:
        status += "; feed sem atualização na janela (não comprova ausência de notícias)"
    return itens,status


def consultar(fonte,inicio,fim,session=None):
    sess = session or requests
    try:
        with sess.get(fonte[3],timeout=(6,15),stream=True,allow_redirects=False,
                      headers={"User-Agent":"FiscalizaGov/2.0 RSS", "Accept":"application/rss+xml, application/atom+xml, application/xml, text/xml"}) as r:
            if r.status_code != 200:
                raise ErroNoticias(f"HTTP {r.status_code}")
            raw = bytearray()
            for bloco in r.iter_content(65536):
                raw.extend(bloco)
                if len(raw)>MAX_FEED:
                    raise ErroNoticias("Feed acima do limite")
        return ler_feed(bytes(raw),fonte,inicio,fim)
    except requests.RequestException:
        raise ErroNoticias("Falha de rede") from None


def coletar(inicio,fim,fontes=None):
    fontes = FONTES if fontes is None else fontes
    def tarefa(fonte):
        try:
            itens,cobertura=consultar(fonte,inicio,fim)
            return itens,cobertura,""
        except ErroNoticias as e:
            return [],"",fonte[0]+": "+str(e)
    with ThreadPoolExecutor(max_workers=4) as pool:
        resultados=list(pool.map(tarefa,fontes))
    registros,avisos,cobertura={},[],[]
    for itens,info,erro in resultados:
        for item in itens:
            registros.setdefault(item["Link"],item)
        if info:
            cobertura.append(info)
        if erro:
            avisos.append(erro)
    return sorted(registros.values(),key=lambda x:(x["Score"],x["Data"]),reverse=True),avisos,cobertura


def janela(dia,dias=1,agora=None):
    agora = agora or dt.datetime.now(BR)
    if dia == agora.date():
        return agora-dt.timedelta(days=dias),agora
    fim=dt.datetime.combine(dia+dt.timedelta(days=1),dt.time.min,BR)-dt.timedelta(microseconds=1)
    return fim-dt.timedelta(days=dias)+dt.timedelta(microseconds=1),fim


# Identificadores completos, com formato explícito. Não associa entidades por nomes parecidos.
PADROES = {
    "CNPJ": re.compile(r"(?<!\d)\d{2}\.\d{3}\.\d{3}/\d{4}-\d{2}(?!\d)"),
    "PNCP": re.compile(r"(?<!\d)\d{14}-[12]-\d{6}/\d{4}(?!\d)"),
    "Processo CNJ": re.compile(r"(?<!\d)\d{7}-\d{2}\.\d{4}\.\d\.\d{2}\.\d{4}(?!\d)"),
    "Processo TCU": re.compile(r"\b\d{3}\.\d{3}/\d{4}-\d\b"),
}


def identificadores(item):
    campos=("Título","Resumo do feed","Objeto","Ementa/Resumo","Processo","Nº PNCP","Sumário","Decisão (trecho)","CNPJ")
    texto=" ".join(str(item.get(k,"")) for k in campos)
    return {(tipo,re.sub(r"\D","",m.group())) for tipo,pat in PADROES.items() for m in pat.finditer(texto)}


def cruzar(noticia,documentos,limite=3):
    ids=identificadores(noticia)
    saida=[]
    for item in documentos:
        comuns=ids & identificadores(item)
        if comuns and item.get("Link"):
            saida.append({"Fonte":item.get("fonte",""),"Link":item["Link"],
                          "Identificadores coincidentes":[f"{t}: {v}" for t,v in sorted(comuns)],
                          "Nota":"Vínculo por identificador; não confirma relação material ou irregularidade."})
        if len(saida)>=limite:
            break
    return saida


if __name__=="__main__":
    agora=dt.datetime.now(BR)
    itens,erros,infos=coletar(agora-dt.timedelta(days=7),agora)
    for linha in infos+erros:
        print(linha)
    print("Total selecionado:",len(itens))
    raise SystemExit(int(bool(erros)))
