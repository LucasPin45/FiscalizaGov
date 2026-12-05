"""Painel de triagem e análise individual; não executa chamadas pagas ao carregar."""
import datetime as dt
import streamlit as st
import analise_ia
import central_inteligencia as core
import dou
import controle
import triagem_controle
import noticias
import pncp
import radar_ia
import segredos
import tab_caderno

PREFIX = "fg_ci_"

GRUPOS = {"Todas": None, "TCU e CGU": ("TCU", "CGU"), "TCU": ("TCU",), "CGU": ("CGU",),
          "DOU": ("DOU",), "PNCP": ("PNCP contratos", "PNCP contratações diretas"),
          "MPF e imprensa": ("MPF", "Imprensa", "Imprensa pública")}


def focar(grupo):
    # Chamado antes de instanciar os widgets de resultado nesta execução.
    st.session_state[PREFIX+"grupo"] = grupo
    st.session_state[PREFIX+"busca"] = ""
    st.session_state.pop(PREFIX+"registro", None)


def previa_controle(linhas):
    """Mostra conteúdo já coletado; não inventa resumos nem chama a IA."""
    fonte = st.radio("Documentos de controle", ["TCU", "CGU"], horizontal=True, key=PREFIX+"prev_fonte")
    termo = st.text_input("Buscar no conteúdo, órgão ou número do documento", key=PREFIX+"prev_busca")
    termos = [controle.normalizar(v) for v in termo.split() if controle.normalizar(v)]
    filtrados = [x for x in linhas if x["fonte"] == fonte and
                 all(v in controle.normalizar(" ".join(str(y) for y in x.values())) for v in termos)]
    classificados = {core.identificador(x):triagem_controle.classificar(x) for x in filtrados}
    temas = [nome for nome,_ in triagem_controle.REGRAS]
    contagens = {nome:sum(any(e["tema"]==nome for e in ev) for ev,_ in classificados.values()) for nome in temas}
    if fonte == "TCU":
        st.markdown("**Triagem por assunto mencionado no documento**")
        st.caption("A classificação local procura expressões nos trechos oficiais, inclusive em contextos de improcedência, alegações ou arquivamento. Não comprova irregularidade, dano ou descumprimento.")
        st.dataframe([{"Tema mencionado":nome,"Documentos":contagens[nome]} for nome in temas],hide_index=True,use_container_width=True)
        tema = st.selectbox("Filtrar por tema de controle",["Todos"]+temas,key=PREFIX+"prev_tema")
        if tema != "Todos":
            filtrados=[x for x in filtrados if any(e["tema"]==tema for e in classificados[core.identificador(x)][0])]
    st.caption(f"{len(filtrados)} documentos de {fonte} no recorte carregado. A busca não abrange documentos fora do recorte.")
    if not filtrados:
        st.info("Nenhum documento desta fonte corresponde à busca.")
        return
    st.dataframe([{"Documento":x.get("Título",""), "Órgão":x.get("Órgão",""), "Data":x.get("Data",""),
                   "Temas mencionados":"; ".join(e["tema"] for e in classificados[core.identificador(x)][0]) or "Sem correspondência textual",
                   "Sumário (trecho)":x.get("Sumário") or "Não disponível no índice",
                   "Decisão (trecho)":x.get("Decisão (trecho)") or "Não disponível no índice",
                   "Fonte oficial":x.get("Link","")} for x in filtrados],
                 column_config={"Fonte oficial":st.column_config.LinkColumn("Fonte oficial",display_text="Abrir"),
                                "Sumário (trecho)":st.column_config.TextColumn("Sumário (trecho)",width="large"),
                                "Decisão (trecho)":st.column_config.TextColumn("Decisão (trecho)",width="large")},
                 hide_index=True, use_container_width=True)
    mapa = {core.identificador(x):x for x in filtrados}
    escolhido = st.selectbox("Ler conteúdo do documento",list(mapa),format_func=lambda k:mapa[k].get("Título") or mapa[k].get("ID controle",""),key=PREFIX+"prev_doc")
    item = mapa[escolhido]
    st.markdown("**" + item.get("Título","Documento") + "**")
    st.caption(" | ".join(str(item[k]) for k in ("Órgão","Processo","Relator","Data","Situação") if item.get(k)))
    ev, valores = classificados[escolhido]
    if ev or valores:
        with st.expander("Pontos de atenção e valores mencionados — conferir contexto",expanded=True):
            for e in ev:
                st.caption(e["tema"]+" | "+e["campo"])
                st.text(e["trecho"])
            for v in valores:
                st.caption(v["valor"]+" | "+v["campo"]+" — valor mencionado, não necessariamente dano.")
                st.text(v["trecho"])
    if item.get("Sumário"):
        st.markdown("**Sumário oficial (trecho)**")
        st.text(item["Sumário"])
    if item.get("Decisão (trecho)"):
        st.markdown("**Decisão ou acórdão (trecho da base oficial)**")
        st.text(item["Decisão (trecho)"])
    if item.get("Recursos (campo da base)"):
        st.markdown("**Recursos registrados na base**")
        st.text(item["Recursos (campo da base)"])
    if not (item.get("Sumário") or item.get("Decisão (trecho)")):
        st.warning("A fonte retornou apenas dados de identificação. Não é possível conhecer os achados sem consultar o documento.")
    if fonte == "CGU":
        st.caption("ID da tarefa: "+str(item.get("ID controle",""))+". Localize pelo título ou órgão no e-Aud, baixe o PDF e anexe na revisão abaixo.")
    else:
        st.caption("Trechos limitados da base oficial; não equivalem ao inteiro teor. Confira relatório, voto, dispositivo e recursos na fonte.")
    if core.link_valido(item.get("Link")):
        st.link_button("Abrir documento ou portal oficial",item["Link"])
    if st.button("Selecionar este documento para análise e minuta",key=PREFIX+"prev_revisar"):
        focar(fonte)
        st.session_state[PREFIX+"registro"]=escolhido
        st.success("Documento selecionado em Registros para revisão, abaixo. Nenhuma chamada paga realizada.")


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
        focar("PNCP")
    st.markdown("#### TCU e CGU — relatórios e julgados")
    st.caption("O CSV oficial do TCU é a rota preferencial e informa a data da sessão. O índice CGU é mensal; não substitui a leitura do e-Aud.")
    dias = st.selectbox("Janela de consulta de controle", [7, 30, 90], index=1, key=PREFIX+"controle_dias")
    hoje = dou.hoje_brasilia()
    if st.button("Consultar TCU e CGU", key=PREFIX+"controle"):
        with st.spinner("Consultando fontes oficiais..."):
            inicio = hoje-dt.timedelta(days=dias-1)
            try:
                t, et, ct = controle.coletar_tcu_preferencial(inicio, hoje)
            except Exception:
                t, et, ct = [], ["TCU: falha inesperada na coleta"], "TCU: consulta incompleta."
            try:
                c, ec, cc = controle.coletar_cgu(inicio, hoje)
            except Exception:
                c, ec, cc = [], ["CGU: falha inesperada na coleta"], "CGU: consulta incompleta."
        st.session_state[PREFIX+"controle_cache"] = (hoje, dias, t+c, et+ec, [ct,cc])
        focar("TCU e CGU")
    resultado_controle = st.session_state.get(PREFIX+"controle_cache")
    if resultado_controle and resultado_controle[:2] == (hoje, dias):
        linhas = resultado_controle[2]
        n_tcu = sum(x["fonte"] == "TCU" for x in linhas)
        n_cgu = sum(x["fonte"] == "CGU" for x in linhas)
        col_tcu, col_cgu = st.columns(2)
        col_tcu.metric("Acórdãos TCU retornados", n_tcu)
        col_cgu.metric("Relatórios CGU retornados", n_cgu)
        for info in resultado_controle[4]:
            st.caption(info)
        if resultado_controle[3]:
            st.warning("; ".join(resultado_controle[3]))
        if not n_tcu or not n_cgu:
            st.info("Se uma fonte retornou zero registros, confira a cobertura acima e experimente a janela de 90 dias. Zero não comprova ausência de documentos.")
        if linhas:
            previa_controle(linhas)
    else:
        st.caption("TCU e CGU ainda não consultados para esta janela.")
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
            focar("TCU")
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
        focar("MPF e imprensa")
    registros = []
    csv_res = st.session_state.get(PREFIX+"tcu_csv_result")
    if csv_res and csv_res[:2] == (hoje,dias):
        registros.extend(csv_res[2])
        st.caption(csv_res[3])
    ctl = st.session_state.get(PREFIX+"controle_cache")
    if ctl and ctl[:2] == (hoje, dias):
        ids_csv = {x.get("ID controle") for x in registros if x["fonte"] == "TCU"}
        registros.extend(x for x in ctl[2] if x["fonte"] != "TCU" or x.get("ID controle") not in ids_csv)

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
    st.markdown("#### Registros para revisão")
    grupo = st.selectbox("Fonte dos registros", list(GRUPOS), key=PREFIX+"grupo")
    fontes_sel = GRUPOS[grupo]
    st.caption(" | ".join(f"{fonte}: {sum(x['fonte']==fonte for x in mapa.values())}" for fonte in sorted({x["fonte"] for x in mapa.values()})) or "Nenhum registro carregado.")
    busca = st.text_input("Filtrar por órgão, assunto, processo ou UF", key=PREFIX+"busca")
    termos = [controle.normalizar(t) for t in busca.split() if controle.normalizar(t)]
    ids = [k for k,x in mapa.items() if (fontes_sel is None or x["fonte"] in fontes_sel) and all(t in controle.normalizar(" ".join(str(v) for v in x.values())) for t in termos)]
    if not ids:
        st.info("Nenhum registro para esta fonte e filtro. Confira os resultados da consulta acima ou mude a fonte. O DOU não substitui automaticamente TCU/CGU.")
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

        if item["fonte"] == "CGU":
            st.markdown("**Consultar conteúdo público do relatório CGU**")
            st.caption("O identificador da tarefa é um candidato a download, não uma associação confirmada. Confira a capa e o número do relatório antes de utilizar.")
            try:
                candidato = controle.url_pdf_cgu(item.get("ID controle"))
            except controle.ErroControle:
                candidato = ""
            url = st.text_input("Link de download oficial e-Aud (pode substituir pelo link correto)", value=candidato, key=PREFIX+"cgu_url_"+escolhido)
            if st.button("Buscar PDF público da CGU e extrair páginas", key=PREFIX+"cgu_buscar_"+escolhido):
                st.session_state.pop(PREFIX+"cgu_pdf_"+escolhido,None)
                with st.spinner("Consultando PDF público..."):
                    try:
                        capa, trecho_cgu, total_cgu = controle.ler_pdf_cgu(url,int(primeira),int(ultima))
                        st.session_state[PREFIX+"cgu_pdf_"+escolhido]=(url,int(primeira),int(ultima),capa,trecho_cgu,total_cgu)
                    except controle.ErroControle as e:
                        st.warning("PDF não lido: "+str(e)+". Localize o relatório no e-Aud e use o link correto ou anexe o arquivo.")
            pdf_cgu=st.session_state.get(PREFIX+"cgu_pdf_"+escolhido)
            if pdf_cgu and pdf_cgu[:3]==(url,int(primeira),int(ultima)):
                _,_,_,capa,trecho_cgu,total_cgu=pdf_cgu
                st.caption("Capa do PDF retornado (trecho)")
                st.text(capa)
                st.caption(f"Páginas selecionadas de {total_cgu} (trecho)")
                st.text(trecho_cgu)
                st.link_button("Abrir PDF retornado",url)
                confirma = core.identificador({"url":url,"capa":capa,"trecho":trecho_cgu,"p1":int(primeira),"p2":int(ultima)})
                if st.checkbox("Conferi a identidade do relatório pela capa e pelo documento oficial", key=PREFIX+"cgu_ok_"+escolhido+"_"+confirma):
                    item["Trecho PDF CGU"] = trecho_cgu
                    item["Páginas totais PDF"] = total_cgu
                    item["Link PDF CGU"] = url
                    item["Link"] = url
                    item["Tipo de evidência"] = "Trecho de PDF público CGU; identidade conferida pelo operador; inteiro teor a verificar"
                    escolhido = core.identificador(item)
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
    if item["fonte"]=="CGU":
        ev_cgu,val_cgu=triagem_controle.classificar(item)
        if ev_cgu or val_cgu:
            with st.expander("Temas e valores mencionados nas páginas lidas"):
                st.caption("Menções textuais, não conclusões de auditoria; confira contexto.")
                for e in ev_cgu:
                    st.caption(e["tema"]+" | "+e["campo"])
                    st.text(e["trecho"])
                for v in val_cgu:
                    st.caption(v["valor"]+" — valor mencionado, não necessariamente dano")
                    st.text(v["trecho"])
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
