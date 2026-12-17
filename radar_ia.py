"""Piloto manual DOU + PNCP. Envia análises ao Telegram, nunca aos logs públicos."""
import argparse
import datetime as dt
import math
import os
import sys

import telegram_entrega

import analise_ia
import dou
import pncp
import controle
import noticias
from historico_alertas import Historico
from notificar_fiscalizagov import TERMOS_PADRAO, ALERTA_PADRAO

LIMITE = 5
DOU_CAMPOS = ["Data", "Seção", "Órgão", "Tipo", "Título", "Ementa/Resumo", "Link", "Score", "Motivos", "Página", "Edição", "ID matéria"]
PNCP_CAMPOS = ["Data", "Órgão", "Unidade", "UF", "Tipo", "Modalidade", "Categoria", "Objeto",
               "Valor", "Valor inicial", "Valor acumulado", "Valor estimado", "Valor homologado",
               "Amparo legal", "Situação", "Processo", "Nº PNCP", "Link", "Score", "Pontos de atenção"]

def registro(row, fonte, campos):
    out = {"fonte": fonte}
    for campo in campos:
        v = row.get(campo)
        if v is None:
            continue
        if isinstance(v, (int, float)):
            if math.isfinite(v):
                out[campo] = v
        else:
            out[campo] = str(v)[:2200 if campo in ("Objeto", "Ementa/Resumo") else 300]
    return out

def selecionar(grupos, limite=LIMITE):
    # Intercala fontes; deduplica pelo identificador/link; limita 5 chamadas por execução.
    limite = min(LIMITE, max(0, limite))
    listas = [iter(g) for g in grupos]
    vistos, saida = set(), []
    while listas and len(saida) < limite:
        proximas = []
        for it in listas:
            if len(saida) >= limite:
                break
            for item in it:
                chave = (("CONTROLE:" + item["fonte"] + ":" + item["ID controle"]) if item.get("ID controle") else (item.get("Nº PNCP") or (("DOU:" + item["ID matéria"]) if item.get("ID matéria") and item["ID matéria"] != "nan" else item.get("Link")) or "")).strip()
                if chave and chave not in vistos:
                    vistos.add(chave)
                    saida.append(item)
                    proximas.append(it)
                    break
        listas = proximas
    return saida

def coletar(data, data_pncp=None):
    data_pncp = data_pncp or data
    grupos, falhas = [], []
    fontes = [
        ("DOU", lambda: dou.coletar_dou(data, dou.SECOES_DISPONIVEIS),
         lambda d: dou.top_diverso(dou.rankear(dou.filtrar(d, TERMOS_PADRAO), ALERTA_PADRAO), 10, 2), DOU_CAMPOS),
        ("PNCP contratos", lambda: pncp.coletar_contratos(data_pncp),
         pncp.avaliar_contratos, PNCP_CAMPOS),
        ("PNCP contratações diretas", lambda: pncp.coletar_dispensas(data_pncp),
         pncp.avaliar_dispensas, PNCP_CAMPOS),
    ]
    for nome, coleta, avaliar, campos in fontes:
        try:
            df, erros = coleta()
            if erros:
                falhas.append(nome + ": coleta parcial/indisponível")
                print(nome + ": coleta parcial; quantidade de avisos=" + str(len(erros)))
            if df.empty:
                continue
            classificados = avaliar(df)
            if classificados.empty:
                continue
            classificados = classificados[classificados["Score"] >= 35].head(10)
            grupos.append([registro(r, nome, campos) for _, r in classificados.iterrows()])
        except Exception:
            falhas.append(nome + ": coleta/classificação falhou")
    return selecionar(grupos), falhas

def enviar(texto, token, chat):
    return telegram_entrega.enviar(token,chat,texto)

class EnvioInterrompido(RuntimeError):
    pass

def executar(data, data_pncp=None):
    data_pncp = data_pncp or data
    token, chat = os.getenv("TELEGRAM_BOT_TOKEN"), os.getenv("TELEGRAM_CHAT_ID")
    if not token or not chat:
        raise RuntimeError("Secrets Telegram ausentes")
    historico = Historico(os.getenv("FG_HISTORICO"), token, dou.hoje_brasilia())
    achados, falhas = coletar(data, data_pncp)
    if historico.aviso:
        falhas.append(historico.aviso)
    tcu, erros_tcu, cobertura_tcu = controle.coletar_tcu_preferencial(data - dt.timedelta(days=13), data)
    cobertura_tcu += " Janela de sessões: 14 dias; um julgado pode reaparecer."
    cgu, erros_cgu, cobertura_cgu = controle.coletar_cgu(data - dt.timedelta(days=1), data)
    falhas.extend(erros_tcu + erros_cgu)
    print(cobertura_tcu)
    print(cobertura_cgu)
    # CGU é índice mensal: jamais inferir irregularidade a partir do título.
    # TCU tem sumário oficial, mas ainda não é leitura do inteiro teor.
    # Só casos com texto e sinal temático positivo entram na triagem TCU; títulos CGU ficam em aviso separado.
    tcu = [x for x in tcu if x.get("Score",0) > 0 or (x.get("Sumário") and not x.get("Decisão (trecho)"))]
    documentos = tcu + cgu + achados
    inicio_noticias, fim_noticias = noticias.janela(data)
    clipping, erros_noticias, infos_noticias = noticias.coletar(inicio_noticias, fim_noticias)
    falhas.extend(erros_noticias)
    for info in infos_noticias + erros_noticias:
        print(info)
    # Clipping em separado: não reduz as cinco vagas do radar documental nem gera gasto de IA.
    novos = lambda grupo: [x for x in grupo if not historico.enviado(x,"documento")]
    achados = selecionar([novos(tcu)[:2], novos(cgu)[:2], novos(achados)])
    # As três dimensões têm contadores separados, sem registrar achados.
    cobertura_parcial = bool(falhas) or "após a última publicação" in cobertura_cgu
    print("COLETA: " + ("parcial" if cobertura_parcial else "sem falha reportada")
          + f"; documentos selecionados={len(achados)}; avisos={len(falhas)}")
    total_in = total_out = chamadas = tentativas = 0
    ia_indisponivel = False
    cont = {"gerados":0,"confirmados":0,"rejeitados":0,"indeterminados":0,
            "convencionais":0,"convencionais_confirmados":0}
    def entregar(tipo, texto, token, chat):
        cont["gerados"] += 1
        if tipo == "convencional":
            cont["convencionais"] += 1
        print("ALERTA: gerado; tipo=" + tipo)
        res = enviar(texto,token,chat)
        estado = res.get("estado")
        if res.get("ok") is True and estado == telegram_entrega.CONFIRMADA:
            cont["confirmados"] += 1
            if tipo == "convencional":
                cont["convencionais_confirmados"] += 1
            print("TELEGRAM: confirmada_api; tipo=" + tipo)
            return
        if estado == telegram_entrega.REJEITADA:
            cont["rejeitados"] += 1
            print("TELEGRAM: rejeitada_api; tipo=" + tipo)
        else:
            cont["indeterminados"] += 1
            print("TELEGRAM: indeterminada; tipo=" + tipo)
        # Não repetir mensagem, nem pagar por análises adicionais se o canal falhou.
        raise EnvioInterrompido("Envio não confirmado")
    interrompido = False
    try:
        entregar("resumo", f"FiscalizaGov IA — DOU {data:%d/%m/%Y} / PNCP {data_pncp:%d/%m/%Y}\n"
               f"{len(achados)} registros novos ou alterados selecionados (sujeito à cobertura do histórico). "
               + ("Cobertura parcial: " + "; ".join(falhas) if falhas else "Fontes consultadas sem erro reportado.")
               + "\n" + cobertura_tcu + "\n" + cobertura_cgu
               + "\nSeleção limitada; decisões e relatórios devem ser verificados. Confira competência federal.", token, chat)
        # Até duas pistas, priorizando uma institucional e uma jornalística, quando disponíveis.
        clipping = [x for x in clipping if not historico.enviado(x,"noticia")]
        pistas = selecionar([[x for x in clipping if x["fonte"]=="MPF"],[x for x in clipping if x["fonte"]!="MPF"]],2)
        for item in pistas:
            conexoes = noticias.cruzar(item,documentos)
            mensagem = ("FiscalizaGov — pista para verificação (sem conclusão de mérito)\n"
                       + item["Veículo"] + " | " + item["Data"] + "\n" + item["Título"] + "\n" + item["Link"]
                       + "\n" + item["Tipo de evidência"] + "\n" + item["Resumo do feed"]
                       + "\nDiligência inicial: localizar documento primário, manifestação do órgão e estágio do caso.")
            for vinculo in conexoes:
                mensagem += "\nPossível vínculo por identificador: " + ", ".join(vinculo["Identificadores coincidentes"]) + "\n" + vinculo["Link"]
            entregar("noticia", mensagem,token,chat)
            historico.registrar(item,"noticia")
        for item in achados:
            if item.get("Tipo de evidência", "").startswith("Somente metadados"):
                entregar("metadados", "FiscalizaGov — documento para leitura (sem conclusão de mérito)\n"
                       + item["fonte"] + "\n" + item.get("Data", "") + " | " + item.get("Título", "")
                       + "\n" + item.get("Link", "") + "\nLeia o inteiro teor antes de propor medida.", token, chat)
                historico.registrar(item,"documento")
                continue
            modo = "ia"
            try:
                if ia_indisponivel:
                    raise analise_ia.ErroIA("IA indisponível nesta execução")
                tentativas += 1
                texto, uso = analise_ia.analisar(item)
                chamadas += 1
                total_in += uso["input_tokens"]
                total_out += uso["output_tokens"]
            except analise_ia.ErroIA as e:
                if not ia_indisponivel:
                    print("IA: resposta não concluída; fallback convencional")
                    total_in += e.uso["input_tokens"]
                    total_out += e.uso["output_tokens"]
                modo = "convencional"
                ia_indisponivel = ia_indisponivel or e.global_
                texto = ("ALERTA CONVENCIONAL — sem análise IA.\\n" + "\\n".join(
                    f"{k}: {item[k]}" for k in ("Órgão", "Data", "Título", "Objeto", "Valor", "Valor estimado", "Sumário", "Decisão (trecho)", "Tipo de evidência", "Pontos de atenção", "Motivos") if k in item)
                    + "\\nNecessária revisão documental; não é comprovação de irregularidade.").replace("\\n", "\n")
            entregar(modo, "FiscalizaGov — análise preliminar (revisão obrigatória)\n"
                   + item["fonte"] + "\n" + item.get("Link", "") + "\n\n" + texto,
                   token, chat)
            historico.registrar(item,"documento")
    except EnvioInterrompido:
        interrompido = True
        print("TELEGRAM: execução interrompida; confira o chat antes de reexecutar.")
    finally:
        print(f"IA: tentativas={tentativas}; concluídas={chamadas}; tokens entrada={total_in}; saída={total_out}")
        print("ENTREGAS: " + "; ".join(f"{k}={v}" for k,v in cont.items()))
    if historico.aviso and historico.aviso not in falhas:
        falhas.append(historico.aviso)
    return int(cobertura_parcial or bool(falhas) or interrompido or chamadas<tentativas or cont["convencionais"]>0)

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--teste", action="store_true")
    p.add_argument("--data", default="")
    args = p.parse_args()
    try:
        if args.teste:
            uso = analise_ia.testar_conexao()
            print(f"Conexão OpenAI OK. Tokens: {uso}")
            return 0
        data = dt.date.fromisoformat(args.data) if args.data else dou.hoje_brasilia()
        data_pncp = data if args.data else pncp.ultimo_dia_util(data)
        if data > dou.hoje_brasilia():
            raise ValueError("Data futura")
        return executar(data, data_pncp)
    except (analise_ia.ErroIA, RuntimeError, ValueError) as e:
        # Não imprimir conteúdo de dados nem detalhes de exceções externas.
        print("Falha controlada: " + (str(e) if isinstance(e, analise_ia.ErroIA) else type(e).__name__), file=sys.stderr)
        return 1

if __name__ == "__main__":
    sys.exit(main())
