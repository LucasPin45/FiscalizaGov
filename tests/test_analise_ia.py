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

if __name__ == "__main__":
    unittest.main()
