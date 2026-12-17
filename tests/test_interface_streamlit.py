"""Smoke tests Streamlit: interface real, serviços externos simulados."""
import unittest
from pathlib import Path
from unittest.mock import patch
import pandas as pd
from streamlit.testing.v1 import AppTest
import dou
import controle
import camara_dados

class TestInterface(unittest.TestCase):
    def test_login_e_abas(self):
        with patch("dou.coletar_dou", side_effect=lambda *a,**k:(pd.DataFrame(columns=dou.COLUNAS),["Fonte simulada indisponível"])):
            at=AppTest.from_file(str(Path(__file__).resolve().parents[1] / "fiscalizagov.py"),default_timeout=60)
            at.secrets["auth"]={"senha":"teste-local-sem-credencial"}
            at.run()
            self.assertEqual(len(at.exception),0)
            self.assertEqual(len(at.tabs),0)
            at.text_input[0].set_value("teste-local-sem-credencial")
            at.button[0].click().run()
            self.assertEqual(len(at.exception),0,[str(e.value) for e in at.exception])
            self.assertIn("🧠 Central de inteligência",[t.label for t in at.tabs])
            self.assertIn("🗂️ Investigações",[t.label for t in at.tabs])
            self.assertIn("🏛️ Câmara dos Deputados",[t.label for t in at.tabs])

    def test_central_registra_caso(self):
        item={"fonte":"TCU","ID controle":"teste","Título":"Documento de teste","Link":"https://www.tcu.gov.br/","Score":1,"Data":"01/12/2026","Tipo de evidência":"Trecho oficial","Decisão (trecho)":"Texto de teste"}
        script="import pandas as pd\nimport tab_inteligencia\nimport dou\ntab_inteligencia.render(pd.DataFrame(columns=dou.COLUNAS),[],[])"
        with patch("controle.coletar_tcu_preferencial",return_value=([item],[],"TCU simulado")),patch("controle.coletar_cgu",return_value=([],[],"CGU simulada")):
            at=AppTest.from_string(script,default_timeout=30)
            at.secrets["auth"]={"senha":"teste"}
            at.run()
            self.assertEqual(len(at.exception),0)
            at.button(key="fg_ci_controle").click().run()
            self.assertEqual(len(at.exception),0,[str(e.value) for e in at.exception])
            at.button(key="fg_ci_caderno_salvar").click().run()
            self.assertEqual(len(at.exception),0)
            self.assertEqual(len(at.session_state["fg_caderno_casos"]),1)

    def test_camara_detalhe(self):
        row={"id":"123","sigla":"RIC","numero":"1","ano":"2026","ementa":"Exemplo","Link":camara_dados.ficha(123)}
        with patch("camara_dados.proposicoes",return_value=([row],[])),patch("camara_dados.detalhe",return_value={"statusProposicao":{"descricaoSituacao":"Exemplo"}}),patch("camara_dados.documentos",return_value=([],[])):
            at=AppTest.from_string("import tab_legislativo\ntab_legislativo.render()",default_timeout=30)
            at.run()
            self.assertEqual(len(at.exception),0)
            at.button(key="fg_leg_consultar").click().run()
            self.assertEqual(len(at.exception),0)
            at.button(key="fg_leg_detalhe").click().run()
            self.assertEqual(len(at.exception),0,[str(e.value) for e in at.exception])

    def test_controle_visivel_com_dou_ja_carregado(self):
        t={"fonte":"TCU","ID controle":"t1","Título":"Acórdão teste","Link":"https://www.tcu.gov.br/","Score":1}
        c={"fonte":"CGU","ID controle":"c1","Título":"Relatório teste","Link":"https://eaud.cgu.gov.br/relatorios","Score":0,"Tipo de evidência":"Somente metadados"}
        script="import pandas as pd\nimport tab_inteligencia\ntab_inteligencia.render(pd.DataFrame([{'Título':'DOU teste','Score':99,'Link':'https://www.in.gov.br/'}]),[],[])"
        with patch("controle.coletar_tcu_preferencial",return_value=([t],[],"TCU simulado")),patch("controle.coletar_cgu",return_value=([c],[],"CGU simulada")):
            at=AppTest.from_string(script,default_timeout=30)
            at.run()
            self.assertEqual(len(at.exception),0)
            at.selectbox(key="fg_ci_grupo").set_value("DOU").run()
            at.text_input(key="fg_ci_busca").set_value("DOU teste").run()
            at.button(key="fg_ci_controle").click().run()
            self.assertEqual(len(at.exception),0,[str(e.value) for e in at.exception])
            self.assertEqual(at.selectbox(key="fg_ci_grupo").value,"TCU e CGU")
            self.assertEqual(at.text_input(key="fg_ci_busca").value,"")
            self.assertEqual(len(at.selectbox(key="fg_ci_registro").options),2)
            self.assertTrue(any("Acórdão teste" in o for o in at.selectbox(key="fg_ci_registro").options))

    def test_controle_vazio_nao_exibe_dou(self):
        script="import pandas as pd\nimport tab_inteligencia\ntab_inteligencia.render(pd.DataFrame([{'Título':'DOU teste','Score':99,'Link':'https://www.in.gov.br/'}]),[],[])"
        with patch("controle.coletar_tcu_preferencial",return_value=([],["TCU: HTTP 429"],"TCU parcial")),patch("controle.coletar_cgu",return_value=([],[],"CGU sem registros")):
            at=AppTest.from_string(script,default_timeout=30)
            at.run()
            at.button(key="fg_ci_controle").click().run()
            self.assertEqual(len(at.exception),0)
            self.assertEqual(at.selectbox(key="fg_ci_grupo").value,"TCU e CGU")
            self.assertFalse(any(x.key=="fg_ci_registro" for x in at.selectbox))

    def test_previa_controle_teor(self):
        import central_inteligencia as core
        t1={"fonte":"TCU","ID controle":"t1","Título":"Acórdão primeiro","Link":"https://www.tcu.gov.br/","Score":1,"Sumário":"Sumário original de teste"}
        t2={"fonte":"TCU","ID controle":"t2","Título":"Acórdão segundo","Link":"https://www.tcu.gov.br/","Score":1,"Decisão (trecho)":"Determinação original de teste"}
        c={"fonte":"CGU","ID controle":"c1","Título":"Relatório teste","Link":"https://eaud.cgu.gov.br/relatorios","Score":0,"Tipo de evidência":"Somente metadados"}
        script="import pandas as pd\nimport tab_inteligencia\nimport dou\ntab_inteligencia.render(pd.DataFrame(columns=dou.COLUNAS),[],[])"
        with patch("controle.coletar_tcu_preferencial",return_value=([t1,t2],[],"TCU simulado")),patch("controle.coletar_cgu",return_value=([c],[],"CGU simulada")):
            at=AppTest.from_string(script,default_timeout=30)
            at.run()
            at.button(key="fg_ci_controle").click().run()
            self.assertEqual(len(at.exception),0,[str(e.value) for e in at.exception])
            at.selectbox(key="fg_ci_prev_doc").set_value(core.identificador(t2)).run()
            self.assertTrue(any(x.value=="Determinação original de teste" for x in at.text))
            at.button(key="fg_ci_prev_revisar").click().run()
            self.assertEqual(len(at.exception),0,[str(e.value) for e in at.exception])
            self.assertEqual(at.selectbox(key="fg_ci_registro").value,core.identificador(t2))
            at.radio(key="fg_ci_prev_fonte").set_value("CGU").run()
            self.assertEqual(len(at.exception),0)
            self.assertTrue(any("apenas dados de identificação" in x.value for x in at.warning))

    def test_triagem_filtra_tema_sem_inferir_dano(self):
        t={"fonte":"TCU","ID controle":"a","Título":"Acórdão A","Link":"https://www.tcu.gov.br/","Decisão (trecho)":"Não houve superfaturamento."}
        outro={"fonte":"TCU","ID controle":"b","Título":"Acórdão B","Link":"https://www.tcu.gov.br/","Decisão (trecho)":"Determinar providências."}
        script="import pandas as pd\nimport tab_inteligencia\nimport dou\ntab_inteligencia.render(pd.DataFrame(columns=dou.COLUNAS),[],[])"
        with patch("controle.coletar_tcu_preferencial",return_value=([t,outro],[],"TCU simulado")),patch("controle.coletar_cgu",return_value=([],[],"CGU simulado")):
            at=AppTest.from_string(script,default_timeout=30)
            at.run()
            at.button(key="fg_ci_controle").click().run()
            at.selectbox(key="fg_ci_prev_tema").set_value("Sobrepreço e superfaturamento").run()
            self.assertEqual(len(at.exception),0,[str(e.value) for e in at.exception])
            self.assertEqual(len(at.selectbox(key="fg_ci_prev_doc").options),1)
            self.assertTrue(any("Não houve superfaturamento" in x.value for x in at.text))
