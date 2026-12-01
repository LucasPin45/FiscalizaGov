"""Interface de consultas legislativas públicas, acionadas pelo operador."""
import streamlit as st
import camara_dados as api
import tab_caderno
import caderno
import dou

def render():
    st.subheader("Acompanhamento legislativo — Câmara dos Deputados")
    st.caption("Consulta de registros oficiais por autoria, tema ou identificador. Não presume equivalência entre proposições.")
    modo=st.radio("Consulta",["Por parlamentar","Por tema — todos os autores"],horizontal=True,key="fg_leg_modo")
    autor=None
    if modo=="Por parlamentar":
        autor=st.text_input("ID do deputado na Câmara (220559 — Julia Zanatta)",value="220559",key="fg_leg_autor")
        if not autor.strip():
            st.info("Informe o ID do parlamentar.")
            return
    else:
        st.caption("Resultados podem incluir autores não parlamentares. Abra o registro para conferir autoria.")
    ano=st.number_input("Ano de apresentação",min_value=2001,max_value=dou.hoje_brasilia().year,value=dou.hoje_brasilia().year,key="fg_leg_ano")
    tipos=st.multiselect("Tipos de proposição",api.TIPOS,default=["RIC","PFC","REQ","PDL","INC"],key="fg_leg_tipos")
    termo=st.text_input("Palavra-chave (indexação da Câmara)",key="fg_leg_termo")
    paginas=st.selectbox("Páginas máximas de consulta",[1,3,5,10],index=1,key="fg_leg_paginas")
    filtro=(modo,autor,int(ano),tuple(tipos),termo,paginas)
    if st.button("Consultar API da Câmara",key="fg_leg_consultar"):
        if not tipos or (modo.startswith("Por tema") and not termo.strip()):
            st.warning("Selecione os tipos e, na consulta geral, informe um tema.")
        else:
            with st.spinner("Consultando registros públicos..."):
                try:
                    rows,avisos=api.proposicoes(ano,tipos,autor,termo,paginas)
                    st.session_state["fg_leg_res"]=(filtro,rows,avisos)
                except api.ErroCamara as e:
                    st.warning(str(e))
    cache=st.session_state.get("fg_leg_res")
    if not cache or cache[0]!=filtro:
        return
    rows,avisos=cache[1:]
    for aviso in avisos:
        st.warning(aviso)
    st.caption(f"{len(rows)} registros retornados no recorte; consulta por palavra-chave não é exaustiva.")
    if not rows:
        return
    st.dataframe([{"Proposição":api.referencia(x),"Ementa":x["ementa"],"ID":x["id"]} for x in rows],hide_index=True,use_container_width=True)
    mapa={x["id"]:x for x in rows}
    i=st.selectbox("Proposição para consultar",list(mapa),format_func=lambda k:api.referencia(mapa[k]),key="fg_leg_id")
    x=mapa[i]
    st.link_button("Ficha oficial da proposição",x["Link"])
    if st.button("Consultar detalhes, autores e tramitação",key="fg_leg_detalhe"):
        try:
            with st.spinner("Consultando dados oficiais..."):
                d=api.detalhe(i)
                a,ea=api.documentos(i,"autores")
                t,et=api.documentos(i,"tramitacoes")
                rel,er=api.documentos(i,"relacionadas")
            st.session_state["fg_leg_dados"]=(i,d,a,t,rel,ea+et+er)
        except api.ErroCamara as e:
            st.warning(str(e))
    dc=st.session_state.get("fg_leg_dados")
    if not dc or dc[0]!=i:
        return
    _,d,a,t,rel,avisos=dc
    for aviso in avisos:
        st.warning(aviso)
    st.write("**Data de apresentação:**",d.get("dataApresentacao") or "Não informada")
    status=d.get("statusProposicao") or {}
    st.write("**Situação:**",status.get("descricaoSituacao") or "Não informada")
    st.write("**Despacho:**",status.get("despacho") or "Não informado")
    if api.url_oficial(d.get("urlInteiroTeor")):
        st.link_button("Inteiro teor disponível na API",d["urlInteiroTeor"])
    st.markdown("#### Autores informados pela Câmara")
    st.dataframe([{"Nome":z.get("nome"),"Tipo":z.get("tipo"),"Ordem de assinatura":z.get("ordemAssinatura"),"Proponente":z.get("proponente")} for z in a],hide_index=True,use_container_width=True)
    st.markdown("#### Tramitações retornadas")
    st.dataframe([{"Data":z.get("dataHora"),"Órgão":z.get("siglaOrgao"),"Descrição":z.get("descricaoTramitacao"),"Despacho":z.get("despacho")} for z in t],hide_index=True,use_container_width=True)
    for n,z in enumerate(t):
        if api.url_oficial(z.get("url")):
            st.link_button(f"Documento de tramitação {n+1}",z["url"])
    st.markdown("#### Proposições relacionadas")
    st.caption("Relações registradas pela API não equivalem necessariamente a respostas a RIC. Confira cada documento.")
    for j,z in enumerate(rel):
        try:
            url=api.ficha(z.get("id"))
        except api.ErroCamara:
            continue
        st.text(f"{z.get('siglaTipo','')} {z.get('numero','')}/{z.get('ano','')} — {z.get('ementa','')}")
        st.link_button("Ficha relacionada "+str(j+1),url)
    casos=tab_caderno.casos()
    if casos:
        ids={c["id"]:c for c in casos}
        destino=st.selectbox("Vincular a um caso existente",list(ids),format_func=lambda k:ids[k]["titulo"],key="fg_leg_caso")
        if st.button("Registrar referência legislativa",key="fg_leg_vincular"):
            try:
                ok=caderno.anexar(ids[destino],api.evidencia(x,d))
                st.success("Referência registrada." if ok else "Esta versão já consta no caso.")
            except ValueError as e:
                st.warning(str(e))
    st.caption("Não calcula prazo regimental, não confirma recebimento de resposta nem protocola documentos.")
