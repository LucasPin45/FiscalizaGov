"""Caderno de casos em memória, com backup local autenticado e criptografado."""
import base64
import datetime as dt
import hashlib
import json
import os
import re
import uuid
from urllib.parse import urlsplit

from cryptography.fernet import Fernet, InvalidToken

ESTADOS = ("Triagem", "Verificação documental", "Em análise", "Minuta em revisão",
           "Protocolado", "Aguardando resposta", "Resposta em análise", "Encerrado")
INSTRUMENTOS = ("A definir", "RIC", "PFC", "Requerimento de fiscalização pelo TCU", "Representação",
                "Audiência pública", "Convite", "Convocação", "PDL", "PL", "Outro")
MAGIC = b"FGCASE1:"
MAX = 5 * 1024 * 1024
CHAVE_SESSAO = "fg_caderno_casos"
CAMPOS_EVIDENCIA = ("fonte","Veículo","ID controle","ID matéria","Nº PNCP","Processo","Data",
                    "Tipo de data","Órgão","Título","Objeto","Link","Tipo de evidência","Sumário",
                    "Decisão (trecho)","Ementa/Resumo","Resumo do feed")


def agora():
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def texto(v, limite):
    return str(v if v is not None else "").strip()[:limite]


def link_seguro(v):
    try:
        p=urlsplit(v)
        return p.scheme in ("http","https") and bool(p.hostname) and not p.username and not p.password
    except (ValueError,TypeError):
        return False


def evidencia(item):
    e = {k:texto(item[k],3500) for k in CAMPOS_EVIDENCIA if item.get(k) is not None}
    if not link_seguro(e.get("Link","")):
        e.pop("Link",None)
    identidade = next((e[k] for k in ("Nº PNCP","ID controle","ID matéria") if e.get(k) and e[k]!="nan"),e.get("Link",""))
    if not identidade:
        identidade = e.get("Título",e.get("Objeto","")) + "|" + e.get("Data","")
    e["id"] = hashlib.sha256((e.get("fonte","")+"|"+identidade).encode()).hexdigest()[:24]
    e["versao"] = hashlib.sha256(json.dumps(e,ensure_ascii=False,sort_keys=True).encode()).hexdigest()[:24]
    e["capturado_em"] = agora()
    return e


def novo(titulo, orgao="", item=None):
    titulo=texto(titulo,300)
    if not titulo:
        raise ValueError("Informe um título.")
    c={"id":uuid.uuid4().hex,"titulo":titulo,"orgao":texto(orgao,300),"objeto":"","valor":"",
       "estado":ESTADOS[0],"instrumento":INSTRUMENTOS[0],"protocolo":"","prazo":"","notas":"",
       "evidencias":[],"historico":[],"criado_em":agora(),"atualizado_em":agora()}
    evento(c,"Caso criado")
    if item:
        anexar(c,item)
    return c


def evento(c,descricao):
    c["historico"].append({"data":agora(),"descricao":texto(descricao,1500)})
    c["atualizado_em"]=agora()


def anexar(c,item):
    e=evidencia(item)
    if any(x["versao"]==e["versao"] for x in c["evidencias"]):
        return False
    if len(c["evidencias"])>=200:
        raise ValueError("Limite de 200 versões por caso.")
    c["evidencias"].append(e)
    evento(c,"Evidência adicionada: "+e.get("Título",e.get("Objeto",e.get("fonte",""))))
    return True


def atualizar(c,campos):
    if campos.get("estado",c["estado"]) not in ESTADOS or campos.get("instrumento",c["instrumento"]) not in INSTRUMENTOS:
        raise ValueError("Estado ou instrumento inválido.")
    limites={"titulo":300,"orgao":300,"objeto":4000,"valor":200,"protocolo":250,"notas":10000,"prazo":10,"estado":80,"instrumento":100}
    novo_campos={k:texto(v,limites[k]) for k,v in campos.items() if k in limites}
    if not novo_campos.get("titulo",c["titulo"]):
        raise ValueError("Informe um título.")
    if novo_campos.get("prazo"):
        try:
            dt.date.fromisoformat(novo_campos["prazo"])
        except ValueError:
            raise ValueError("Prazo inválido.") from None
    alterados=[k for k,v in novo_campos.items() if c.get(k)!=v]
    if alterados:
        c.update(novo_campos)
        evento(c,"Campos atualizados: "+", ".join(alterados))
    return bool(alterados)


def prazo_status(c,hoje):
    if not c.get("prazo") or c.get("estado")=="Encerrado":
        return "Sem prazo ativo"
    dias=(dt.date.fromisoformat(c["prazo"])-hoje).days
    if dias<0:
        return "Prazo registrado vencido"
    if dias==0:
        return "Prazo registrado vence hoje"
    return f"{dias} dia(s) restantes"


def validar(casos):
    if not isinstance(casos,list) or len(casos)>500:
        raise ValueError("Backup inválido ou acima de 500 casos.")
    ids=set()
    campos=set(novo("validação"))
    for c in casos:
        if not isinstance(c,dict) or set(c)!=campos or not re.fullmatch(r"[a-f0-9]{32}",str(c.get("id",""))) or c["id"] in ids:
            raise ValueError("Estrutura de caso inválida.")
        ids.add(c["id"])
        if any(not isinstance(v,str) for k,v in c.items() if k not in ("evidencias","historico")):
            raise ValueError("Campo de caso inválido.")
        if c["estado"] not in ESTADOS or c["instrumento"] not in INSTRUMENTOS or not c["titulo"]:
            raise ValueError("Estado, instrumento ou título inválido.")
        if c["prazo"]:
            dt.date.fromisoformat(c["prazo"])
        if not isinstance(c["evidencias"],list) or len(c["evidencias"])>200 or not isinstance(c["historico"],list):
            raise ValueError("Histórico ou evidências inválidos.")
        for e in c["evidencias"]:
            if not isinstance(e,dict) or not all(isinstance(v,str) for v in e.values()) or not all(re.fullmatch(r"[a-f0-9]{24}",e.get(k,"")) for k in ("id","versao")):
                raise ValueError("Evidência inválida.")
            if e.get("Link") and not link_seguro(e["Link"]):
                raise ValueError("Link de evidência inválido.")
        for h in c["historico"]:
            if not isinstance(h,dict) or set(h)!={"data","descricao"} or not all(isinstance(v,str) for v in h.values()):
                raise ValueError("Evento inválido.")
    return casos


def chave(senha,salt):
    if len(senha)<12:
        raise ValueError("Use senha de backup com pelo menos 12 caracteres.")
    return Fernet(base64.urlsafe_b64encode(hashlib.scrypt(senha.encode(),salt=salt,n=16384,r=8,p=1,dklen=32)))


def exportar(casos,senha):
    validar(casos)
    raw=json.dumps({"schema":1,"casos":casos},ensure_ascii=False,allow_nan=False).encode()
    if len(raw)>MAX:
        raise ValueError("Backup excede 5 MB.")
    salt=os.urandom(16)
    return MAGIC+salt+chave(senha,salt).encrypt(raw)


def importar(raw,senha):
    if len(raw)>MAX*2 or not raw.startswith(MAGIC):
        raise ValueError("Arquivo de backup inválido ou acima do limite.")
    salt=raw[len(MAGIC):len(MAGIC)+16]
    try:
        decoded=chave(senha,salt).decrypt(raw[len(MAGIC)+16:])
        doc=json.loads(decoded)
        if not isinstance(doc,dict) or doc.get("schema")!=1:
            raise ValueError("Versão incompatível.")
        return validar(doc.get("casos"))
    except (InvalidToken, UnicodeError, ValueError, TypeError) as e:
        raise ValueError("Senha incorreta ou backup inválido.") from None


def mesclar(atuais,recebidos):
    """Importação aditiva; não sobrescreve caso local conflitante."""
    validar(atuais)
    validar(recebidos)
    ids={c["id"]:c for c in atuais}
    conflitos=0
    for c in recebidos:
        if c["id"] not in ids:
            ids[c["id"]]=c
        elif ids[c["id"]]!=c:
            conflitos+=1
    return validar(list(ids.values())),conflitos
