"""Consultas públicas à Câmara. Sem classificação política ou protocolo automático."""
import datetime as dt
import re
from urllib.parse import urlsplit
import requests

BASE="https://dadosabertos.camara.leg.br/api/v2"
TIPOS=("RIC","PFC","REQ","PDL","INC","PL","PLP","PEC")
MAX_PAGINAS=10

class ErroCamara(RuntimeError):
    pass

def id_valido(v):
    s=str(v)
    if not re.fullmatch(r"[1-9]\d{0,11}",s):
        raise ErroCamara("Identificador inválido")
    return s

def consultar(caminho,params=None,session=None):
    sess=session or requests
    try:
        r=sess.get(BASE+caminho,params=params or {},headers={"Accept":"application/json"},timeout=(8,30),allow_redirects=False)
        if r.status_code!=200:
            raise ErroCamara(f"Câmara HTTP {r.status_code}")
        p=r.json()
        if not isinstance(p,dict) or "dados" not in p:
            raise ErroCamara("Formato da resposta não reconhecido")
        return p
    except (requests.RequestException,ValueError):
        raise ErroCamara("Falha de rede ou JSON") from None

def listar(caminho,params=None,paginas=3,session=None):
    dados,avisos=[],[]
    for pagina in range(1,max(1,min(paginas,MAX_PAGINAS))+1):
        try:
            p=consultar(caminho,{**(params or {}),"pagina":pagina,"itens":100},session)
            rows=p["dados"]
            if not isinstance(rows,list) or any(not isinstance(x,dict) for x in rows):
                raise ErroCamara("Lista inválida")
        except ErroCamara as e:
            avisos.append(str(e))
            break
        dados.extend(rows)
        links=p.get("links") or []
        mais=any(isinstance(x,dict) and x.get("rel")=="next" for x in links)
        if not mais:
            break
        if pagina==max(1,min(paginas,MAX_PAGINAS)):
            avisos.append("Limite de páginas atingido; resultados parciais.")
    return dados,avisos

def ficha(id_):
    return "https://www.camara.leg.br/proposicoesWeb/fichadetramitacao?idProposicao="+id_valido(id_)

def proposicoes(ano,tipos,autor=None,termo="",paginas=3,session=None):
    ano=int(ano)
    if not 2001<=ano<=2100 or not tipos or any(t not in TIPOS for t in tipos):
        raise ErroCamara("Ano ou tipo inválido")
    params={"ano":ano,"siglaTipo":",".join(tipos),"ordem":"DESC","ordenarPor":"id"}
    if autor:
        params["idDeputadoAutor"]=id_valido(autor)
    if termo.strip():
        params["keywords"]=termo.strip()[:150]
    rows,avisos=listar("/proposicoes",params,paginas,session)
    out={}
    for x in rows:
        try:
            i=id_valido(x.get("id"))
        except ErroCamara:
            avisos.append("Registro sem identificador válido.")
            continue
        out[i]={"id":i,"sigla":str(x.get("siglaTipo") or ""),"numero":str(x.get("numero") or ""),
                "ano":str(x.get("ano") or ""),"ementa":str(x.get("ementa") or ""),"Link":ficha(i)}
    return list(out.values()),avisos

def detalhe(id_,session=None):
    i=id_valido(id_)
    d=consultar("/proposicoes/"+i,session=session)["dados"]
    if not isinstance(d,dict):
        raise ErroCamara("Detalhes não reconhecidos")
    return d

def documentos(id_,sufixo,session=None,paginas=3):
    if sufixo not in ("autores","tramitacoes","relacionadas"):
        raise ErroCamara("Consulta inválida")
    # Consultas de detalhe podem rejeitar pagina/itens.
    caminho="/proposicoes/"+id_valido(id_)+"/"+sufixo
    try:
        payload=consultar(caminho,session=session)
        rows=payload["dados"]
        if not isinstance(rows,list) or any(not isinstance(x,dict) for x in rows):
            raise ErroCamara("Lista de detalhes inválida")
        mais=any(isinstance(x,dict) and x.get("rel")=="next" for x in (payload.get("links") or []))
        return rows, ["A API indica páginas adicionais; consulte a ficha oficial para ver a lista completa."] if mais else []
    except ErroCamara as e:
        return [],[sufixo+": "+str(e)]

def url_oficial(v):
    try:
        p=urlsplit(v or "")
        return p.scheme=="https" and (p.hostname=="camara.leg.br" or (p.hostname or "").endswith(".camara.leg.br")) and not p.username and not p.password and p.port in (None,443)
    except (ValueError,TypeError):
        return False

def referencia(x):
    return f"{x['sigla']} {x['numero']}/{x['ano']}"

def evidencia(x,d):
    s=d.get("statusProposicao") or {}
    return {"fonte":"Câmara dos Deputados","ID controle":x["id"],"Título":referencia(x),
            "Link":x["Link"],"Data":str(d.get("dataApresentacao") or ""),
            "Tipo de data":"Apresentação, conforme API","Ementa/Resumo":x["ementa"],
            "Tipo de evidência":"Registro legislativo público; situação: "+str(s.get("descricaoSituacao") or "não informada")}

if __name__=="__main__":
    rows,avisos=proposicoes(dt.date.today().year,["RIC"],autor=220559,paginas=1)
    print("Consulta pública de proposições: ",len(rows),"registros")
    for a in avisos:
        print(a)
    if not rows:
        raise SystemExit(1)
    d=detalhe(rows[0]["id"])
    for tipo in ("autores","tramitacoes","relacionadas"):
        x,e=documentos(rows[0]["id"],tipo,paginas=1)
        print(tipo,len(x),"; ".join(e))
        avisos.extend(e)
    raise SystemExit(int(bool(avisos)))
