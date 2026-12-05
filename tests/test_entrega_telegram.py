import contextlib
import datetime as dt
import io
import os
import unittest
from unittest.mock import Mock, patch
import requests
import analise_ia
import radar_ia
import telegram_entrega as tg
import notificar_fiscalizagov as notif

class TestEntrega(unittest.TestCase):
    def test_transporte_sem_repetir(self):
        for exc in (requests.ConnectionError("URL COM TOKEN PRIVADO"),requests.Timeout("TOKEN PRIVADO")):
            sess=Mock()
            sess.post.side_effect=exc
            self.assertEqual(tg.enviar("token","chat","achado",session=sess)["estado"],tg.INDETERMINADA)
            sess.post.assert_called_once()

    def test_aceitacao_e_rejeicao(self):
        sess=Mock()
        sess.post.return_value.status_code=200
        sess.post.return_value.json.return_value={"ok":True,"result":{"message_id":12}}
        self.assertEqual(tg.enviar("token","chat","achado",session=sess)["estado"],tg.CONFIRMADA)
        sess.post.return_value.status_code=403
        sess.post.return_value.json.return_value={"ok":False,"description":"SEGREDO"}
        self.assertEqual(tg.enviar("token","chat","achado",session=sess),{"ok":False,"estado":tg.REJEITADA,"http":403})

    def test_resposta_sem_confirmacao(self):
        sess=Mock()
        sess.post.return_value.status_code=200
        sess.post.return_value.json.return_value={"ok":True}
        self.assertEqual(tg.enviar("token","chat","achado",session=sess)["estado"],tg.INDETERMINADA)

    def rodar_radar(self,envios):
        itens=[{"fonte":"DOU","Link":"https://example.org/a","Título":"TEOR RESERVADO A"},
               {"fonte":"DOU","Link":"https://example.org/b","Título":"TEOR RESERVADO B"}]
        out=io.StringIO()
        with patch.dict(os.environ,{"TELEGRAM_BOT_TOKEN":"TOKEN TESTE","TELEGRAM_CHAT_ID":"chat","FG_HISTORICO":""}), \
             patch("radar_ia.coletar",return_value=(itens,["PNCP parcial"])), \
             patch("controle.coletar_tcu_preferencial",return_value=([],[],"TCU teste")), \
             patch("controle.coletar_cgu",return_value=([],[],"CGU teste")), \
             patch("noticias.coletar",return_value=([],[],[])), \
             patch("analise_ia.analisar",side_effect=[analise_ia.ErroIA("TEOR IA PRIVADO",uso={"input_tokens":10,"output_tokens":2}),("ANALISE PRIVADA",{"input_tokens":20,"output_tokens":3})]) as ia, \
             patch("radar_ia.enviar",side_effect=envios) as enviar, \
             patch("radar_ia.Historico") as hist,contextlib.redirect_stdout(out):
            hist.return_value.aviso=""
            hist.return_value.enviado.return_value=False
            codigo=radar_ia.executar(dt.date(2026,12,3))
            return codigo,out.getvalue(),ia.call_count,enviar.call_args_list,hist.return_value.registrar.call_count

    def test_fallback_e_proximo_documento(self):
        ok={"ok":True,"estado":tg.CONFIRMADA}
        codigo,log,n,envios,reg=self.rodar_radar([ok,ok,ok])
        self.assertEqual(codigo,1)
        self.assertEqual(n,2)
        self.assertEqual(reg,2)
        self.assertIn("ALERTA CONVENCIONAL",envios[1].args[0])
        self.assertIn("ANALISE PRIVADA",envios[2].args[0])
        self.assertIn("COLETA: parcial",log)
        self.assertIn("convencionais_confirmados=1",log)
        self.assertIn("confirmados=3",log)
        for secreto in ("TEOR RESERVADO","TEOR IA PRIVADO","ANALISE PRIVADA","TOKEN TESTE"):
            self.assertNotIn(secreto,log)

    def test_envio_indeterminado_para_sem_repetir(self):
        ok={"ok":True,"estado":tg.CONFIRMADA}
        codigo,log,n,envios,reg=self.rodar_radar([ok,{"ok":False,"estado":tg.INDETERMINADA}])
        self.assertEqual(codigo,1)
        self.assertEqual(n,1)
        self.assertEqual(len(envios),2)
        self.assertEqual(reg,0)
        self.assertIn("indeterminados=1",log)
        self.assertIn("convencionais_confirmados=0",log)

    def test_dou_falha_sem_log_de_token(self):
        out=io.StringIO()
        with patch("notificar_fiscalizagov.telegram_send",return_value={"ok":False,"estado":tg.INDETERMINADA,"description":"TOKEN PRIVADO"}) as envio,contextlib.redirect_stdout(out),contextlib.redirect_stderr(out):
            with self.assertRaises(SystemExit):
                notif._enviar_ou_falhar("token","chat","ACHADO PRIVADO")
            envio.assert_called_once()
        self.assertIn("indeterminada",out.getvalue())
        self.assertNotIn("TOKEN PRIVADO",out.getvalue())
        self.assertNotIn("ACHADO PRIVADO",out.getvalue())
