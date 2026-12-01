"""Painel de triagem e análise individual; não executa chamadas pagas ao carregar."""
import datetime as dt
import streamlit as st
import analise_ia
import central_inteligencia as core
import dou
import pncp
import radar_ia
import segredos

PREFIX = "fg_ci_"


def render(dou_rank, dou_erros, dou_datas):
    st.subheader("Central de inteligência e fiscalização")
    st.caption("Triagem integrada, evidências e minutas preliminares. Score é sinal para revisão, não prova de irregularidade.")
    st.info("Nenhuma análise paga é feita ao abrir esta aba. Resultados da sessão não são gravados no GitHub.")
    chave = segredos.valor("OPENAI_API_KEY", st.secrets)
    if not chave:
        st.caption("API de IA não configurada neste servidor. Use a exportação do registro para revisão no ChatGPT; o radar Telegram usa os secrets do GitHub separadamente.")
    if dou_erros:
        st.warning("DOU da seleção atual com cobertura parcial ou indisponível.")
    if dou_datas:
        st.caption("DOU selecionado: " + ", ".join(d.strftime("%d/%m/%Y") for d in dou_datas))
    data = st.date_input("Data de publicação PNCP", value=pncp.ultimo_dia_util(dou.hoje_brasilia()),
                         max_value=dou.hoje_brasilia(), key=PREFIX+"data")
    if st.button("Consultar contratos e contratações diretas", key=PREFIX+"coletar"):
        grupos, falhas = [], []
        with st.spinner("Consultando PNCP..."):
            for nome, coletar, avaliar in (
                ("PNCP contratos", pncp.coletar_contratos, pncp.avaliar_contratos),
                ("PNCP contratações diretas", pncp.coletar_dispensas, pncp.avaliar_dispensas),
            ):
                try:
                    df, erros = coletar(data)
                    if erros:
                        falhas.append(nome + ": cobertura parcial")
                    if not df.empty:
                        df = avaliar(df)
                        df = df[df["Score"] >= 35].head(20)
                        grupos.extend(radar_ia.registro(r, nome, radar_ia.PNCP_CAMPOS) for _,r in df.iterrows())
                except Exception:
                    falhas.append(nome + ": falha de coleta")
        st.session_state[PREFIX+"pncp"] = (data, grupos, falhas)
    registros = []
    if not dou_rank.empty:
        d = dou_rank[dou_rank["Score"] >= 35].head(30)
        registros.extend(radar_ia.registro(r, "DOU", radar_ia.DOU_CAMPOS) for _,r in d.iterrows())
    cache = st.session_state.get(PREFIX+"pncp")
    if cache and cache[0] == data:
        registros.extend(cache[1])
        if cache[2]:
            st.warning("; ".join(cache[2]))
    else:
        st.caption("PNCP ainda não consultado para esta data.")
    mapa = {core.identificador(x):x for x in registros}
    if not mapa:
        st.info("Nenhum registro selecionado. Confira a cobertura e consulte o PNCP.")
        return
    fontes = sorted({x["fonte"] for x in mapa.values()})
    fontes_sel = st.multiselect("Fontes", fontes, default=fontes, key=PREFIX+"fontes")
    ids = [k for k,x in mapa.items() if x["fonte"] in fontes_sel]
    if not ids:
        return
    st.metric("Registros disponíveis para revisão", len(ids))
    def rotulo(k):
        x = mapa[k]
        return f"{x['fonte']} | {x.get('Score','-')} | {x.get('Título') or x.get('Objeto','')}"[:150]
    escolhido = st.selectbox("Escolha um registro", ids, format_func=rotulo, key=PREFIX+"registro")
    item = mapa[escolhido]
    for k,v in item.items():
        if k != "Link":
            st.text(f"{k}: {v}")
    if core.link_valido(item.get("Link")):
        st.link_button("Abrir evidência original", item["Link"])
    st.download_button("Baixar contexto para análise no ChatGPT", core.pacote(item),
                       file_name=f"fiscalizagov_{escolhido}.txt", key=PREFIX+"contexto")
    resultados = st.session_state.setdefault(PREFIX+"resultados", {})
    chamadas = st.session_state.get(PREFIX+"chamadas",0)
    st.caption(f"Chamadas manuais nesta sessão: {chamadas}/5 (limite por sessão, não por conta).")
    if st.button("Gerar análise e minuta com IA", key=PREFIX+"analisar",
                 disabled=not chave or chamadas >= 5 or escolhido in resultados):
        st.session_state[PREFIX+"chamadas"] = chamadas + 1
        with st.spinner("Analisando registro..."):
            try:
                texto, uso = analise_ia.analisar(item, chave=chave)
                resultados[escolhido] = (texto, uso)
            except analise_ia.ErroIA as e:
                st.error(str(e))
            except (TypeError, ValueError):
                st.error("Registro inválido para análise.")
    if escolhido in resultados:
        texto, uso = resultados[escolhido]
        st.caption(f"Tokens: {uso['input_tokens']} entrada / {uso['output_tokens']} saída.")
        st.text_area("Minuta preliminar — revisão obrigatória", value=texto, height=320, disabled=True, key=PREFIX+"texto_"+escolhido)
        st.download_button("Baixar análise e minuta em Word", core.docx_minuta(item,texto),
                           file_name=f"fiscalizagov_{escolhido}.docx",
                           mime="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                           key=PREFIX+"docx_"+escolhido)
