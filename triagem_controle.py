"""Triagem lexical explicável de documentos públicos; não classifica culpabilidade."""
import re

REGRAS = (
    ("Sobrepreço e superfaturamento", r"\bsobrepre[cç]o\b|\bsuperfaturament\w*"),
    ("Ressarcimento e pagamentos", r"\bressarciment\w*|\bpagamentos?\s+indevid\w*|\bdano[s]?\s+ao\s+er[áa]rio|\bimput(?:ar|a[çc][ãa]o)\s+(?:de\s+)?d[ée]bito"),
    ("Determinações e cumprimento", r"\bdescumpriment\w*|\bdescumpri[du]\w*|\bdetermina[çc][õoãa]\w*|\bdeterminar\b|\bmonitoramento\b"),
    ("Cautelares", r"\bcautelar(?:es)?\b"),
    ("Licitações e contratos", r"\blicita[çc][ãaõo]\w*|\bcontrata[çc][ãaõo]\w*|\binexigibilidade"),
    ("Irregularidades e auditoria", r"\birregularidade[s]?\b|\bfalha[s]?\s+(?:na|no|de|em)\b|\bachados?\s+de\s+auditoria"),
    ("Santa Catarina", r"\bsanta catarina\b"),
)
COMPILADAS = [(nome,re.compile(padrao,re.I)) for nome,padrao in REGRAS]
CAMPOS = ("Sumário","Decisão (trecho)","Trecho PDF CGU","Trecho PDF fornecido pelo usuário")
VALOR = re.compile(r"R\$\s*\d+(?:[.,]\d+)*(?:\s+(?:milh[ãa]o|milh[õo]es|bilh[ãa]o|bilh[õo]es|mil)\b)?",re.I)

def recorte(texto, match, raio=135):
    a,b=max(0,match.start()-raio),min(len(texto),match.end()+raio)
    return ("…" if a else "")+texto[a:b]+("…" if b<len(texto) else "")

def classificar(item):
    """Só campos de conteúdo; título e metadados não são achados."""
    evidencias=[]
    for nome,padrao in COMPILADAS:
        for campo in CAMPOS:
            texto=str(item.get(campo) or "")
            m=padrao.search(texto)
            if m:
                evidencias.append({"tema":nome,"campo":campo,"trecho":recorte(texto,m)})
                break
    valores=[]
    for campo in CAMPOS:
        texto=str(item.get(campo) or "")
        for m in VALOR.finditer(texto):
            v=m.group()
            if v not in [x["valor"] for x in valores]:
                valores.append({"valor":v,"campo":campo,"trecho":recorte(texto,m,100)})
            if len(valores)>=5:
                break
        if len(valores)>=5:
            break
    return evidencias,valores

def trecho_decisao(texto, limite=2400):
    """Conserva começo e contexto de termos posteriores, em ordem original."""
    if len(texto)<=limite:
        return texto
    inicio=texto[:limite//2]
    intervalos=[]
    usado=len(inicio)
    for _,padrao in COMPILADAS:
        m=padrao.search(texto, len(inicio))
        if not m:
            continue
        a,b=max(len(inicio),m.start()-130),min(len(texto),m.end()+130)
        if any(a<y and b>x for x,y in intervalos):
            continue
        if usado+b-a+9>limite:
            continue
        intervalos.append((a,b))
        usado+=b-a+5
    if not intervalos:
        return texto[:limite-4]+" […]"
    return inicio+"".join("\n[…]\n"+texto[a:b] for a,b in sorted(intervalos))+" […]"
