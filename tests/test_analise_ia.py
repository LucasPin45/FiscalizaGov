import unittest
from unittest.mock import Mock

import analise_ia
import radar_ia

class TestIA(unittest.TestCase):
    def test_conexao_mock(self):
        sess = Mock()
        sess.post.return_value.status_code = 200
        sess.post.return_value.json.return_value = {
            "status": "completed",
            "output": [{"type": "message", "content": [{"type": "output_text", "text": "OK"}]}],
            "usage": {"input_tokens": 20, "output_tokens": 1},
        }
        self.assertEqual(analise_ia.testar_conexao(chave="fake", session=sess)["output_tokens"], 1)
        payload = sess.post.call_args.kwargs["json"]
        self.assertFalse(payload["store"])
        self.assertEqual(payload["model"], "gpt-6-luna")
        self.assertEqual(payload["max_output_tokens"], 32)

    def test_erro_http_sem_vazar_corpo(self):
        sess = Mock()
        sess.post.return_value.status_code = 401
        with self.assertRaisesRegex(analise_ia.ErroIA, "HTTP 401"):
            analise_ia.testar_conexao(chave="fake", session=sess)

    def test_limite_entrada(self):
        sess = Mock()
        with self.assertRaises(analise_ia.ErroIA):
            analise_ia.responder("teste", "x" * 6001, chave="fake", session=sess)
        sess.post.assert_not_called()

    def test_selecao_limite_e_deduplicacao(self):
        a = [{"Link": f"https://example.com/{i}"} for i in range(10)]
        b = [{"Link": "https://example.com/0"}, {"Link": "https://example.com/b"}]
        res = radar_ia.selecionar([a,b], 99)
        self.assertEqual(len(res), 5)
        self.assertEqual(len({x["Link"] for x in res}), 5)
        self.assertIn(b[1], res)

    def test_incompleta_isolada(self):
        sess=Mock()
        sess.post.return_value.status_code=200
        sess.post.return_value.json.return_value={
            "status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},
            "usage":{"input_tokens":23,"output_tokens":1200}}
        with self.assertRaises(analise_ia.ErroIA) as ctx:
            analise_ia.responder("teste","registro",chave="fake",session=sess)
        self.assertFalse(ctx.exception.global_)
        self.assertEqual(ctx.exception.uso["output_tokens"],1200)

    def test_http_global(self):
        sess=Mock()
        sess.post.return_value.status_code=429
        with self.assertRaises(analise_ia.ErroIA) as ctx:
            analise_ia.responder("teste","registro",chave="fake",session=sess)
        self.assertTrue(ctx.exception.global_)

    def _resp(self, status, texto="", saida=0, motivo=None):
        r = Mock(status_code=200)
        p = {"status": status, "usage": {"input_tokens": 10, "output_tokens": saida},
             "output": [{"type": "message", "content": [{"type": "output_text", "text": texto}]}] if texto else []}
        if motivo:
            p["incomplete_details"] = {"reason": motivo}
        r.json.return_value = p
        return r

    def test_resposta_cortada_repete_uma_vez_com_teto_maior(self):
        sess = Mock()
        sess.post.side_effect = [self._resp("incomplete", saida=1200, motivo="max_output_tokens"),
                                 self._resp("completed", "ANALISE", saida=1500)]
        texto, uso = analise_ia.analisar({"Título": "x"}, chave="fake", session=sess)
        self.assertEqual(texto, "ANALISE")
        self.assertEqual(sess.post.call_count, 2)
        self.assertEqual(sess.post.call_args_list[0].kwargs["json"]["max_output_tokens"], analise_ia.MAX_SAIDA)
        self.assertEqual(sess.post.call_args_list[1].kwargs["json"]["max_output_tokens"], analise_ia.MAX_SAIDA_REPETICAO)
        self.assertEqual(uso["output_tokens"], 2700)  # uso da tentativa cortada também é contado

    def test_cortada_duas_vezes_falha_com_uso_somado(self):
        sess = Mock()
        sess.post.side_effect = [self._resp("incomplete", saida=1200, motivo="max_output_tokens"),
                                 self._resp("incomplete", saida=2400, motivo="max_output_tokens")]
        with self.assertRaises(analise_ia.ErroIA) as c:
            analise_ia.analisar({"Título": "x"}, chave="fake", session=sess)
        self.assertEqual(sess.post.call_count, 2)
        self.assertEqual(c.exception.uso["output_tokens"], 3600)

    def test_filtro_de_conteudo_nao_repete(self):
        sess = Mock()
        sess.post.return_value = self._resp("incomplete", saida=5, motivo="content_filter")
        with self.assertRaises(analise_ia.ErroIA):
            analise_ia.analisar({"Título": "x"}, chave="fake", session=sess)
        self.assertEqual(sess.post.call_count, 1)


    def test_codigo_saida_so_falha_quando_exige_acao(self):
        self.assertEqual(radar_ia.codigo_saida([]), 0)
        # fontes isoladas, notícias e histórico: cobertura parcial, job verde
        self.assertEqual(radar_ia.codigo_saida(["PNCP contratos: coleta parcial/indisponível",
                                                "G1 — política: HTTP 500", "OpenAI: análise incompleta"]), 0)
        todas = ["DOU: x", "PNCP contratos: x", "PNCP contratações diretas: x", "TCU: x", "CGU: x"]
        self.assertEqual(radar_ia.codigo_saida(todas), 1)          # nada confiável coletado
        self.assertEqual(radar_ia.codigo_saida(todas[:-1]), 0)      # CGU ainda respondeu
        self.assertEqual(radar_ia.codigo_saida([], ia_global=True), 1)   # chave/cota/limite da IA


if __name__ == "__main__":
    unittest.main()
