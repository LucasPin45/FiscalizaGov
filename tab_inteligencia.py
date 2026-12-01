"""Painel de triagem e análise individual; não executa chamadas pagas ao carregar."""
import datetime as dt
import streamlit as st
import analise_ia
import central_inteligencia as core
import dou
import controle
import noticias
import pncp
import radar_ia
import segredos
import tab_caderno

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
    st.markdown("#### TCU e CGU — relatórios e julgados")
    st.caption("O CSV oficial do TCU é a rota preferencial e informa a data da sessão. O índice CGU é mensal; não substitui a leitura do e-Aud.")
    dias = st.selectbox("Janela de consulta de controle", [7, 30, 90], index=1, key=PREFIX+"controle_dias")
    hoje = dou.hoje_brasilia()
    if st.button("Consultar TCU e CGU", key=PREFIX+"controle"):
        with st.spinner("Consultando fontes oficiais..."):
            t, et, ct = controle.coletar_tcu_preferencial(hoje-dt.timedelta(days=dias-1), hoje)
            c, ec, cc = controle.coletar_cgu(hoje-dt.timedelta(days=dias-1), hoje)
        st.session_state[PREFIX+"controle_cache"] = (hoje, dias, t+c, et+ec, [ct,cc])
    st.link_button("Baixar arquivos oficiais de acórdãos TCU", controle.TCU_CATALOGO)
    st.caption("A consulta baixa o CSV oficial; a importação manual também está disponível. A consulta é local ao servidor da aplicação e não usa IA.")
    csv_tcu = st.file_uploader("CSV oficial TCU (limite do servidor Streamlit)", type=["csv"], key=PREFIX+"tcu_csv")
    if csv_tcu and st.button("Ler acórdãos do CSV", key=PREFIX+"ler_tcu_csv"):
        import io
        try:
            csv_tcu.seek(0)
            stream = io.TextIOWrapper(csv_tcu, encoding="utf-8-sig", newline="")
            try:
                acs, cobertura = controle.ler_tcu_csv(stream, hoje-dt.timedelta(days=dias-1), hoje)
            finally:
                stream.detach()
            st.session_state[PREFIX+"tcu_csv_result"] = (hoje, dias, acs, cobertura)
        except (controle.ErroControle, UnicodeError) as e:
            st.warning(str(e))
    st.markdown("#### MPF e imprensa — pistas documentais")
    st.caption("Clipping de fontes públicas; não representa confirmação de irregularidade. Não acessa artigos restritos.")
    dias_noticias = st.selectbox("Janela de publicação das notícias", [1,3,7],key=PREFIX+"not_dias")
    if st.button("Consultar notícias públicas",key=PREFIX+"not_consultar"):
        with st.spinner("Consultando feeds..."):
            ni,nf=noticias.janela(hoje,dias_noticias)
            itens,erros,infos=noticias.coletar(ni,nf)
        st.session_state[PREFIX+"not_cache"]=(hoje,dias_noticias,itens,erros,infos)
    registros = []
    csv_res = st.session_state.get(PREFIX+"tcu_csv_result")
    if csv_res and csv_res[:2] == (hoje,dias):
        registros.extend(csv_res[2])
        st.caption(csv_res[3])
    ctl = st.session_state.get(PREFIX+"controle_cache")
    if ctl and ctl[:2] == (hoje, dias):
        ids_csv = {x.get("ID controle") for x in registros if x["fonte"] == "TCU"}
        registros.extend(x for x in ctl[2] if x["fonte"] != "TCU" or x.get("ID controle") not in ids_csv)
        for mensagem in ctl[4]:
            st.caption(mensagem)
        if ctl[3]:
            st.warning("; ".join(ctl[3]))
        st.caption(f"TCU/CGU: {len(ctl[2])} registros no recorte consultado.")
    else:
        st.caption("TCU e CGU ainda não consultados para esta janela.")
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
    not_cache=st.session_state.get(PREFIX+"not_cache")
    if not_cache and not_cache[:2]==(hoje,dias_noticias):
        with st.expander("Cobertura dos feeds",expanded=bool(not_cache[3])):
            for linha in not_cache[4]:
                st.caption(linha)
            for linha in not_cache[3]:
                st.warning(linha)
        documentos=list(registros)
        for nota in not_cache[2]:
            item=dict(nota)
            vinculos=noticias.cruzar(item,documentos)
            if vinculos:
                item["Vínculos documentais (a conferir)"]=vinculos
            registros.append(item)
        st.caption(f"{len(not_cache[2])} pistas no recorte.")
    mapa = {core.identificador(x):x for x in registros}
    if not mapa:
        st.info("Nenhum registro selecionado. Confira a cobertura e consulte o PNCP.")
        return
    fontes = sorted({x["fonte"] for x in mapa.values()})
    fontes_sel = st.multiselect("Fontes", fontes, default=fontes, key=PREFIX+"fontes")
    busca = st.text_input("Filtrar por órgão, assunto, processo ou UF", key=PREFIX+"busca")
    termos = [controle.normalizar(t) for t in busca.split() if controle.normalizar(t)]
    ids = [k for k,x in mapa.items() if x["fonte"] in fontes_sel and all(t in controle.normalizar(" ".join(str(v) for v in x.values())) for t in termos)]
    if not ids:
        return
    st.metric("Registros disponíveis para revisão", len(ids))
    def rotulo(k):
        x = mapa[k]
        return f"{x['fonte']} | {x.get('Score','-')} | {x.get('Título') or x.get('Objeto','')}"[:150]
    escolhido = st.selectbox("Escolha um registro", ids, format_func=rotulo, key=PREFIX+"registro")
    item = dict(mapa[escolhido])
    if item["fonte"] in ("TCU", "CGU"):
        if item["fonte"] == "CGU":
            st.caption("Pesquise o ID da tarefa no e-Aud para abrir o relatório; o índice não fornece URL individual verificada.")
        st.caption("Sumários e metadados não equivalem ao inteiro teor. Abra o documento oficial e selecione as páginas relevantes.")
        if core.link_valido(item.get("PDF oficial")):
            st.link_button("Abrir PDF oficial do TCU", item["PDF oficial"])
        arquivo = st.file_uploader("Anexar PDF público oficial (máx. 15 MB)", type=["pdf"], key=PREFIX+"pdf_"+escolhido)
        primeira = st.number_input("Primeira página do PDF", min_value=1, value=1, step=1, key=PREFIX+"p1_"+escolhido)
        ultima = st.number_input("Última página do PDF (até cinco)", min_value=1, value=3, step=1, key=PREFIX+"p2_"+escolhido)
        if arquivo and st.button("Extrair trecho das páginas", key=PREFIX+"extrair_"+escolhido):
            try:
                trecho, total = controle.extrair_pdf(arquivo.getvalue(), int(primeira), int(ultima))
                st.session_state[PREFIX+"trecho_"+escolhido] = (trecho, total)
            except controle.ErroControle as e:
                st.session_state.pop(PREFIX+"trecho_"+escolhido, None)
                st.warning(str(e))
        if PREFIX+"trecho_"+escolhido in st.session_state:
            trecho,total = st.session_state[PREFIX+"trecho_"+escolhido]
            item["Trecho PDF fornecido pelo usuário"] = trecho
            item["Páginas totais PDF"] = total
            item["Tipo de evidência"] = "Trecho de PDF anexado; origem e contexto a confirmar"
            # Evita reutilizar análise anterior se as páginas mudarem.
            escolhido = core.identificador(item)
    if item["fonte"] in ("MPF","Imprensa","Imprensa pública"):
        st.warning("Notícia não é conclusão de mérito. A IA poderá sugerir diligências e perguntas, nunca tratar o relato como prova.")
        for i,vinculo in enumerate(item.get("Vínculos documentais (a conferir)",[])):
            st.caption(vinculo["Nota"])
            if core.link_valido(vinculo["Link"]):
                st.link_button("Abrir documento relacionado "+str(i+1),vinculo["Link"])
    for k,v in item.items():
        if k != "Link":
            st.text(f"{k}: {v}")
    if core.link_valido(item.get("Link")):
        st.link_button("Abrir evidência original", item["Link"])
    st.download_button("Baixar contexto para análise no ChatGPT", core.pacote(item),
                       file_name=f"fiscalizagov_{escolhido}.txt", key=PREFIX+"contexto")
    tab_caderno.salvar_ocorrencia(item)
    if item.get("Tipo de evidência","").startswith("Somente metadados"):
        st.warning("Para gerar minuta deste documento, anexe as páginas do relatório. O título sozinho não comprova achados.")
    resultados = st.session_state.setdefault(PREFIX+"resultados", {})
    chamadas = st.session_state.get(PREFIX+"chamadas",0)
    st.caption(f"Chamadas manuais nesta sessão: {chamadas}/5 (limite por sessão, não por conta).")
    if st.button("Gerar análise e minuta com IA", key=PREFIX+"analisar",
                 disabled=not chave or chamadas >= 5 or escolhido in resultados or item.get("Tipo de evidência","").startswith("Somente metadados")):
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
