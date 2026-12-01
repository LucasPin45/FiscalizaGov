"""Fontes oficiais de controle: API TCU e índice mensal de auditorias CGU."""
import csv
import datetime as dt
import io
import re
import unicodedata
from urllib.parse import urlparse

import requests

TCU_API = "https://dados-abertos.apps.tcu.gov.br/api/acordao/recupera-acordaos"
CGU_CSV = "https://dadosabertos-download.cgu.gov.br/Auditorias/Auditorias.csv"
TCU_PORTAL = "https://pesquisa.apps.tcu.gov.br/"
CGU_PORTAL = "https://eaud.cgu.gov.br/relatorios"
MAX_CSV = 30 * 1024 * 1024
MAX_PDF = 15 * 1024 * 1024


class ErroControle(RuntimeError):
    pass


def texto(v):
    return " ".join(str(v or "").split())


def normalizar(v):
    return re.sub(r"[^a-z0-9]", "", unicodedata.normalize("NFKD", texto(v)).encode("ascii", "ignore").decode().lower())


def data(v):
    for fmt in ("%d/%m/%Y", "%Y-%m-%d", "%d-%m-%Y"):
        try:
            return dt.datetime.strptime(texto(v)[:10], fmt).date()
        except ValueError:
            pass
    return None


def link_oficial(url, orgao):
    try:
        u = urlparse(texto(url))
        host = u.hostname or ""
        dominio = "tcu.gov.br" if orgao == "TCU" else "cgu.gov.br"
        if u.scheme == "https" and (host == dominio or host.endswith("." + dominio)) and not u.username and not u.password and u.port in (None, 443):
            return u.geturl()
    except ValueError:
        pass
    return ""


def baixar(url, limite, session=None):
    sess = session or requests
    try:
        with sess.get(url, timeout=(10, 45), stream=True, allow_redirects=False,
                      headers={"User-Agent": "FiscalizaGov/2.0 (dados publicos)"} ) as r:
            if r.status_code != 200:
                raise ErroControle(f"HTTP {r.status_code}")
            out = bytearray()
            for chunk in r.iter_content(65536):
                out.extend(chunk)
                if len(out) > limite:
                    raise ErroControle("Arquivo acima do limite")
            return bytes(out)
    except requests.RequestException:
        raise ErroControle("Falha de rede") from None


def tcu_item(row):
    numero = texto(row.get("numeroAcordao"))
    ano = texto(row.get("anoAcordao"))
    colegiado = texto(row.get("colegiado"))
    titulo = texto(row.get("titulo")) or f"Acórdão {numero}/{ano} — {colegiado}"
    sumario = texto(row.get("sumario"))[:2400]
    link = link_oficial(row.get("urlAcordao"), "TCU")
    pdf = link_oficial(row.get("urlArquivoPDF"), "TCU")
    identificador = texto(row.get("key")) or "/".join((numero, ano, colegiado))
    return {
        "fonte": "TCU", "ID controle": identificador, "Título": titulo,
        "Data": texto(row.get("dataSessao")), "Tipo de data": "Sessão; publicação não informada",
        "Número": numero, "Ano": ano, "Colegiado": colegiado,
        "Relator": texto(row.get("relator")), "Situação": texto(row.get("situacao")),
        "Tipo": texto(row.get("tipo")), "Sumário": sumario,
        "Link": link or pdf or TCU_PORTAL, "PDF oficial": pdf,
        "Tipo de evidência": "Sumário oficial; inteiro teor e recursos a verificar" if sumario else "Somente metadados",
        "Score": 0,
    }


def coletar_tcu(inicio, fim, session=None, paginas=5, quantidade=100):
    """Consulta limitada por índice; API não documenta ordenação nem filtro temporal."""
    sess = session or requests
    itens, avisos, vistos = [], [], set()
    examinados = 0
    for pagina in range(max(1, min(paginas, 20))):
        try:
            r = sess.get(TCU_API, params={"inicio": pagina * quantidade, "quantidade": quantidade},
                         timeout=(10, 40), headers={"Accept": "application/json"})
            if r.status_code != 200:
                raise ErroControle(f"HTTP {r.status_code}")
            rows = r.json()
            if not isinstance(rows, list) or any(not isinstance(x, dict) for x in rows):
                raise ErroControle("Formato não reconhecido")
        except (requests.RequestException, ValueError, ErroControle) as e:
            avisos.append("TCU: " + (str(e) if isinstance(e, ErroControle) else "falha de rede/formato"))
            break
        examinados += len(rows)
        for row in rows:
            dia = data(row.get("dataSessao"))
            if not dia or not inicio <= dia <= fim:
                continue
            item = tcu_item(row)
            chave = item["ID controle"]
            if chave and chave not in vistos:
                vistos.add(chave)
                itens.append(item)
        if len(rows) < quantidade:
            break
    itens.sort(key=lambda x: data(x["Data"]) or dt.date.min, reverse=True)
    return itens, avisos, f"TCU: {examinados} registros examinados por índice; ordenação/ cobertura temporal integral não garantidas. Data da sessão, não da publicação."


def ler_cgu(raw, inicio, fim):
    if len(raw) > MAX_CSV:
        raise ErroControle("CSV acima do limite")
    try:
        s = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        s = raw.decode("cp1252", errors="replace")
    try:
        dialect = csv.Sniffer().sniff(s[:8000], delimiters=";,\t")
        reader = csv.DictReader(io.StringIO(s), dialect=dialect)
        cab = {normalizar(x): x for x in (reader.fieldnames or [])}
        def campo(*nomes):
            return next((cab[normalizar(n)] for n in nomes if normalizar(n) in cab), None)
        ident = campo("Id da Tarefa", "Id Tarefa", "ID_TAREFA")
        titulo = campo("Título do Relatório", "Título", "Titulo Relatorio")
        pub = campo("Data de Publicação", "Data Publicacao")
        if not all((ident, titulo, pub)):
            raise ErroControle("Cabeçalho CSV da CGU não reconhecido")
        cols = {
            "Órgão": campo("Nome do Órgão Superior", "Sigla do Órgão Superior"),
            "Unidade": campo("Nome da Unidade Auditada", "Sigla da Unidade Auditada"),
            "UF": campo("UF"), "Município": campo("Município"),
            "Tipo": campo("Tipo de Serviço"), "ID auditoria": campo("Id da Auditoria"),
        }
        itens, ultima, vistos, n = [], None, set(), 0
        for row in reader:
            n += 1
            dia = data(row.get(pub))
            if not dia:
                continue
            ultima = max(ultima or dia, dia)
            id_ = texto(row.get(ident))
            if not inicio <= dia <= fim or not re.fullmatch(r"\d+", id_) or id_ in vistos:
                continue
            vistos.add(id_)
            item = {"fonte": "CGU", "ID controle": id_, "Título": texto(row.get(titulo)),
                    "Data": dia.strftime("%d/%m/%Y"), "Tipo de data": "Publicação no índice",
                    "Link": "https://eaud.cgu.gov.br/relatorio/" + id_,
                    "Tipo de evidência": "Somente metadados; relatório integral ainda não lido", "Score": 0}
            item.update({k: texto(row.get(v)) for k,v in cols.items() if v})
            itens.append(item)
        if n == 0 or ultima is None:
            raise ErroControle("CSV sem datas/relatórios reconhecidos")
    except csv.Error:
        raise ErroControle("CSV inválido") from None
    itens.sort(key=lambda x: data(x["Data"]), reverse=True)
    return itens, ultima, n


def coletar_cgu(inicio, fim, session=None):
    try:
        itens, ultima, n = ler_cgu(baixar(CGU_CSV, MAX_CSV, session), inicio, fim)
        return itens, [], f"CGU: índice mensal ({n} linhas); publicação mais recente no arquivo: {ultima:%d/%m/%Y}. Não é uma fonte em tempo real."
    except ErroControle as e:
        return [], ["CGU: " + str(e)], "CGU: índice não validado."


def extrair_pdf(raw, primeira=1, ultima=3):
    """Extrai somente páginas solicitadas, sem OCR nem executar conteúdo do PDF."""
    from pypdf import PdfReader
    if len(raw) > MAX_PDF or not raw.startswith(b"%PDF-"):
        raise ErroControle("PDF inválido ou acima de 15 MB")
    if not 1 <= primeira <= ultima or ultima - primeira > 4:
        raise ErroControle("Selecione entre uma e cinco páginas")
    try:
        reader = PdfReader(io.BytesIO(raw))
        if reader.is_encrypted:
            raise ErroControle("PDF protegido")
        total = len(reader.pages)
        if ultima > total:
            raise ErroControle(f"Documento contém {total} páginas")
        partes = []
        restante = 3300
        for n in range(primeira, ultima + 1):
            trecho = texto(reader.pages[n-1].extract_text())
            if trecho and restante > 0:
                parte = f"[Página PDF {n}] {trecho[:restante]}"
                partes.append(parte)
                restante -= len(parte)
        if not partes:
            raise ErroControle("Sem texto extraível nas páginas; PDF pode ser digitalizado")
        return "\n".join(partes), total
    except ErroControle:
        raise
    except Exception:
        raise ErroControle("Não foi possível ler o PDF") from None


def main():
    hoje = dt.date.today()
    inicio = hoje - dt.timedelta(days=90)
    falhas = []
    for fn in (coletar_tcu, coletar_cgu):
        itens, erros, cobertura = fn(inicio, hoje)
        print(cobertura, "Registros no período:", len(itens))
        for e in erros:
            print(e)
        falhas.extend(erros)
    return int(bool(falhas))


if __name__ == "__main__":
    raise SystemExit(main())
