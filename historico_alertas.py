"""Deduplicação de entregas, apenas impressões HMAC de registros públicos.

Cache descartável, sem conteúdo, credenciais, nomes ou minutas; não é banco de investigações.
"""
import datetime as dt
import hashlib
import hmac
import json
import os
from pathlib import Path
import re

MAX_REGISTROS=3000
DIAS=30
EXCLUIR={"Score","Motivos","Pontos de atenção"}

class Historico:
    def __init__(self, arquivo, segredo, hoje=None):
        self.arquivo=Path(arquivo) if arquivo else None
        self.chave=hmac.new(segredo.encode(),b"FiscalizaGov/alertas/v1",hashlib.sha256).digest()
        self.hoje=hoje or dt.date.today()
        self.dados={}
        self.aviso=""
        if self.arquivo and self.arquivo.is_file():
            try:
                if self.arquivo.stat().st_size>500000:
                    raise ValueError()
                raw=json.loads(self.arquivo.read_text(encoding="utf-8"))
                if not isinstance(raw,dict):
                    raise ValueError()
                for k,v in raw.items():
                    if not re.fullmatch(r"[a-f0-9]{64}",k) or not isinstance(v,str):
                        continue
                    dia=dt.date.fromisoformat(v)
                    if 0 <= (self.hoje-dia).days <= DIAS:
                        self.dados[k]=v
            except (OSError,ValueError,TypeError):
                self.dados={}
                self.aviso="Histórico indisponível; alertas podem se repetir."

    def assinatura(self,item,canal):
        campos={k:v for k,v in item.items() if k not in EXCLUIR}
        raw=json.dumps([canal,campos],sort_keys=True,ensure_ascii=False,default=str).encode()
        return hmac.new(self.chave,raw,hashlib.sha256).hexdigest()

    def enviado(self,item,canal):
        return self.assinatura(item,canal) in self.dados

    def registrar(self,item,canal):
        self.dados[self.assinatura(item,canal)]=self.hoje.isoformat()
        if len(self.dados)>MAX_REGISTROS:
            self.dados=dict(sorted(self.dados.items(),key=lambda kv:kv[1],reverse=True)[:MAX_REGISTROS])
        if self.arquivo:
            try:
                self.arquivo.parent.mkdir(parents=True,exist_ok=True)
                tmp=self.arquivo.with_suffix(".tmp")
                tmp.write_text(json.dumps(self.dados),encoding="utf-8")
                os.replace(tmp,self.arquivo)
            except OSError:
                self.aviso="Não foi possível salvar o histórico; alertas podem se repetir."
