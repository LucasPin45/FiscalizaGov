"""Envio único ao Telegram; sem logs do corpo, URL, token ou conteúdo."""
import requests

CONFIRMADA = "confirmada_api"
REJEITADA = "rejeitada_api"
INDETERMINADA = "indeterminada"

def enviar(token,chat,texto,*,html=False,session=None):
    """Confirma apenas aceitação pela API, não leitura pelo destinatário."""
    sess=session or requests
    payload={"chat_id":chat,"text":texto[:4000 if html else 3900],
             "disable_web_page_preview":True}
    if html:
        payload["parse_mode"]="HTML"
    try:
        resposta=sess.post("https://api.telegram.org/bot"+token+"/sendMessage",
                           json=payload,timeout=20,allow_redirects=False)
        dados=resposta.json()
        if not isinstance(dados,dict):
            return {"ok":False,"estado":INDETERMINADA}
        if resposta.status_code==200 and dados.get("ok") is True:
            resultado=dados.get("result")
            if isinstance(resultado,dict) and type(resultado.get("message_id")) is int:
                return {"ok":True,"estado":CONFIRMADA}
        if 400<=resposta.status_code<500 and dados.get("ok") is False:
            return {"ok":False,"estado":REJEITADA,"http":resposta.status_code}
    except (requests.RequestException,ValueError):
        pass
    # Timeout, conexão interrompida, HTTP 5xx ou resposta inválida:
    # a mensagem pode ter sido aceita. Não repetir automaticamente.
    return {"ok":False,"estado":INDETERMINADA}
