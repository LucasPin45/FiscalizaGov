import unittest
from unittest.mock import Mock
import camara_dados as c

class TestCamara(unittest.TestCase):
    def test_consulta_autor(self):
        s=Mock()
        s.get.return_value.status_code=200
        s.get.return_value.json.return_value={"dados":[{"id":123,"siglaTipo":"RIC","numero":7,"ano":2026,"ementa":"Teste"}],"links":[]}
        r,e=c.proposicoes(2026,["RIC"],220559,session=s)
        self.assertEqual(len(r),1)
        self.assertFalse(e)
        self.assertEqual(s.get.call_args.kwargs["params"]["idDeputadoAutor"],"220559")
        self.assertTrue(r[0]["Link"].endswith("123"))

    def test_paginacao_parcial(self):
        s=Mock()
        s.get.return_value.status_code=200
        s.get.return_value.json.return_value={"dados":[],"links":[{"rel":"next"}]}
        _,e=c.listar("/proposicoes",paginas=1,session=s)
        self.assertIn("parciais",e[0])

    def test_falha(self):
        s=Mock()
        s.get.return_value.status_code=429
        r,e=c.proposicoes(2026,["RIC"],session=s)
        self.assertEqual(r,[])
        self.assertIn("429",e[0])

    def test_links(self):
        self.assertFalse(c.url_oficial("https://camara.leg.br.exemplo.com/"))
        self.assertTrue(c.url_oficial("https://www.camara.leg.br/"))
        with self.assertRaises(c.ErroCamara):
            c.ficha("../1")

    def test_detalhes_sem_paginacao(self):
        s=Mock()
        s.get.return_value.status_code=200
        s.get.return_value.json.return_value={"dados":[{"nome":"Autor de teste"}],"links":[]}
        rows,avisos=c.documentos(123,"autores",session=s)
        self.assertEqual(len(rows),1)
        self.assertEqual(avisos,[])
        self.assertEqual(s.get.call_args.kwargs["params"],{})

    def test_detalhes_parciais(self):
        s=Mock()
        s.get.return_value.status_code=200
        s.get.return_value.json.return_value={"dados":[],"links":[{"rel":"next"}]}
        _,avisos=c.documentos(123,"tramitacoes",session=s)
        self.assertIn("páginas adicionais",avisos[0])
