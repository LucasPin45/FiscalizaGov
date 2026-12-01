"""Caderno privado de sessão; backup cifrado salvo pelo operador."""
import datetime as dt
import streamlit as st
import caderno as core
import dou


def casos():
    return st.session_state.setdefault(core.CHAVE_SESSAO,[])


def salvar_ocorrencia(item):
    st.markdown("#### Acompanhar esta ocorrência")
    st.caption("Salva na sessão do caderno. Exporte backup criptografado para manter após reinício.")
    opcoes={"novo":"Novo caso"}
    opcoes.update({c["id"]:c["titulo"] for c in casos()})
    destino=st.selectbox("Destino da evidência",list(opcoes),format_func=opcoes.get,key="fg_ci_caderno_destino")
    if st.button("Adicionar ao caderno de investigações",key="fg_ci_caderno_salvar"):
        try:
            if destino=="novo":
                c=core.novo(item.get("Título") or item.get("Objeto") or "Ocorrência para revisar",item.get("Órgão",""),item)
                if len(casos())>=500:
                    raise ValueError("Limite de 500 casos por sessão.")
                casos().append(c)
                st.success("Caso criado. Abra a aba Investigações para acompanhar.")
            else:
                c=next(c for c in casos() if c["id"]==destino)
                st.success("Evidência registrada." if core.anexar(c,item) else "Esta versão já está registrada.")
        except ValueError as e:
            st.warning(str(e))


def render():
    st.subheader("Caderno de investigações")
    st.warning("Armazenamento somente na sessão autenticada. Não é banco persistente nem cofre de documentos: exporte o backup antes de fechar ou reiniciar o app. Evite dados pessoais desnecessários e documentos sigilosos.")
    st.caption("Nenhum caso é gravado no GitHub, enviado ao Telegram ou à OpenAI por este módulo. O backup criptografado permanece sob sua guarda; o servidor processa os dados em memória.")
    st.metric("Casos nesta sessão",len(casos()))
    with st.expander("Backup privado e restauração",expanded=True):
        st.caption("Senha independente de pelo menos 12 caracteres. Não há recuperação de senha. Guarde o arquivo e a senha separadamente, fora de repositórios públicos.")
        senha=st.text_input("Senha do backup",type="password",key="fg_cad_senha")
        if st.button("Preparar backup criptografado",key="fg_cad_exportar"):
            try:
                st.session_state["fg_cad_backup"]=core.exportar(casos(),senha)
            except ValueError as e:
                st.session_state.pop("fg_cad_backup",None)
                st.warning(str(e))
        if st.session_state.get("fg_cad_backup"):
            st.download_button("Baixar backup preparado (.fgcase)",st.session_state["fg_cad_backup"],
                               file_name=f"investigacoes_{dou.hoje_brasilia()}.fgcase",mime="application/octet-stream",
                               key="fg_cad_download")
            st.caption("Este arquivo é um retrato do momento em que foi preparado. Prepare novamente após editar casos.")
        upload=st.file_uploader("Restaurar backup criptografado",type=["fgcase"],key="fg_cad_import")
        if upload and st.button("Importar sem sobrescrever casos atuais",key="fg_cad_restaurar"):
            try:
                recibidos=core.importar(upload.getvalue(),senha)
                combinado,conflitos=core.mesclar(casos(),recibidos)
                st.session_state[core.CHAVE_SESSAO]=combinado
                st.success(f"Restauração concluída. {conflitos} conflitos preservaram a versão local.")
            except ValueError as e:
                st.warning(str(e))
    with st.expander("Cadastrar caso manualmente"):
        with st.form("fg_cad_novo"):
            titulo=st.text_input("Título")
            orgao=st.text_input("Órgão fiscalizado")
            if st.form_submit_button("Cadastrar"):
                try:
                    if len(casos())>=500:
                        raise ValueError("Limite de 500 casos por sessão.")
                    casos().append(core.novo(titulo,orgao))
                    st.rerun()
                except ValueError as e:
                    st.warning(str(e))
    if not casos():
        st.info("Nenhum caso cadastrado. Adicione uma ocorrência na Central de Inteligência ou crie um caso manualmente.")
        return
    filtro=st.multiselect("Situação",core.ESTADOS,default=list(core.ESTADOS),key="fg_cad_filtro")
    selecionados=[c for c in casos() if c["estado"] in filtro]
    hoje=dou.hoje_brasilia()
    st.dataframe([{"Caso":c["titulo"],"Órgão":c["orgao"],"Situação":c["estado"],"Instrumento":c["instrumento"],
                   "Prazo":c["prazo"],"Acompanhamento":core.prazo_status(c,hoje),"Evidências":len(c["evidencias"])}
                  for c in selecionados],use_container_width=True,hide_index=True)
    if not selecionados:
        return
    mapa={c["id"]:c for c in selecionados}
    id_=st.selectbox("Selecionar caso",list(mapa),format_func=lambda k:mapa[k]["titulo"],key="fg_cad_id")
    c=mapa[id_]
    with st.form("fg_cad_editar_"+id_):
        titulo=st.text_input("Título",c["titulo"])
        orgao=st.text_input("Órgão",c["orgao"])
        objeto=st.text_area("Objeto e fatos a verificar",c["objeto"])
        valor=st.text_input("Valor informado (identifique estimativa, contrato ou dano comprovado)",c["valor"])
        estado=st.selectbox("Situação",core.ESTADOS,index=core.ESTADOS.index(c["estado"]))
        instrumento=st.selectbox("Instrumento escolhido",core.INSTRUMENTOS,index=core.INSTRUMENTOS.index(c["instrumento"]))
        protocolo=st.text_input("Número de protocolo/proposição (se existente)",c["protocolo"])
        prazo=st.text_input("Prazo confirmado manualmente (AAAA-MM-DD; vazio = sem prazo)",c["prazo"])
        notas=st.text_area("Notas de trabalho, providências e manifestação do órgão",c["notas"])
        if st.form_submit_button("Salvar alterações"):
            try:
                core.atualizar(c,dict(titulo=titulo,orgao=orgao,objeto=objeto,valor=valor,estado=estado,instrumento=instrumento,protocolo=protocolo,prazo=prazo,notas=notas))
                st.rerun()
            except ValueError as e:
                st.warning(str(e))
    st.caption("Prazo inserido pelo operador; não é cálculo jurídico automático.")
    st.subheader("Evidências e versões")
    for i,e in enumerate(reversed(c["evidencias"])):
        with st.expander(e.get("Título") or e.get("Objeto") or e.get("fonte","Evidência")):
            for k,v in e.items():
                if k!="Link":
                    st.text(f"{k}: {v}")
            if core.link_seguro(e.get("Link","")):
                st.link_button("Abrir fonte",e["Link"])
    with st.form("fg_cad_ev_"+id_):
        origem=st.text_input("Fonte da evidência complementar")
        titulo_ev=st.text_input("Título/documento")
        url=st.text_input("Link público")
        trecho=st.text_area("Trecho e referência (página, data, identificador)")
        if st.form_submit_button("Registrar evidência"):
            if not titulo_ev.strip() or not core.link_seguro(url):
                st.warning("Informe título e link HTTP(S) válido.")
            else:
                try:
                    core.anexar(c,{"fonte":origem,"Título":titulo_ev,"Link":url,"Ementa/Resumo":trecho,"Tipo de evidência":"Informada pelo operador; verificar"})
                    st.rerun()
                except ValueError as e:
                    st.warning(str(e))
    st.subheader("Linha do tempo")
    with st.form("fg_cad_evento_"+id_):
        descricao=st.text_area("Nova diligência, resposta ou decisão")
        if st.form_submit_button("Registrar evento"):
            if descricao.strip():
                core.evento(c,descricao)
                st.rerun()
    for h in reversed(c["historico"]):
        st.text(h["data"]+" — "+h["descricao"])
