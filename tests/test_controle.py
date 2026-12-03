import datetime as dt
import unittest
from unittest.mock import Mock
import controle

D = dt.date(2026,12,1)

class TestControle(unittest.TestCase):
    def test_cgu_csv(self):
        raw = ("Id da Tarefa;Título do Relatório;Data de Publicação;Nome do Órgão Superior;UF\n"
               "123;Auditoria de teste;01/12/2026;Órgão teste;SC\n"
               "124;Antigo;01/01/2025;Outro;DF\n").encode()
        itens, ultima, n = controle.ler_cgu(raw, D, D)
        self.assertEqual((len(itens),ultima,n),(1,D,2))
        self.assertEqual(itens[0]["Link"],controle.CGU_PORTAL)
        self.assertTrue(itens[0]["Tipo de evidência"].startswith("Somente metadados"))

    def test_cgu_schema(self):
        with self.assertRaises(controle.ErroControle):
            controle.ler_cgu(b"foo;bar\n1;2\n",D,D)

    def test_tcu(self):
        session=Mock()
        session.get.return_value.status_code=200
        session.get.return_value.json.return_value=[
            {"key":"a","numeroAcordao":1,"anoAcordao":2026,"dataSessao":"01/12/2026",
             "sumario":"Determinação de teste","urlAcordao":"https://pesquisa.apps.tcu.gov.br/teste",
             "urlArquivoPDF":"https://dados-abertos.apps.tcu.gov.br/teste.pdf"}
        ]
        itens,erros,cobertura=controle.coletar_tcu(D,D,session=session)
        self.assertEqual(len(itens),1)
        self.assertFalse(erros)
        self.assertIn("sessão",cobertura)
        self.assertEqual(itens[0]["Sumário"],"Determinação de teste")

    def test_tcu_falha(self):
        session=Mock()
        session.get.return_value.status_code=502
        itens,erros,_=controle.coletar_tcu(D,D,session=session)
        self.assertFalse(itens)
        self.assertIn("HTTP 502",erros[0])

    def test_links_e_pdf(self):
        self.assertFalse(controle.link_oficial("https://tcu.gov.br.exemplo.com/","TCU"))
        self.assertFalse(controle.link_oficial("http://tcu.gov.br/","TCU"))
        self.assertTrue(controle.link_oficial("https://pesquisa.apps.tcu.gov.br/","TCU"))
        with self.assertRaises(controle.ErroControle):
            controle.extrair_pdf(b"html")

    def test_csv_tcu(self):
        import io
        raw = ("KEY|NUMACORDAO|ANOACORDAO|COLEGIADO|DATASESSAO|DECISAO|SITUACAO|PROC|RECURSOS\n"
               "abc|123|2026|Plenário|01/12/2026|Determinar medidas|Oficializado|TC 001|Recurso informado\n"
               "def|124|2026|Plenário|01/12/2026|Texto|Invalidado|TC 002|\n")
        itens,cobertura=controle.ler_tcu_csv(io.StringIO(raw),D,D)
        self.assertEqual(len(itens),1)
        self.assertEqual(itens[0]["Decisão (trecho)"],"Determinar medidas")
        self.assertEqual(itens[0]["Recursos (campo da base)"],"Recurso informado")
        self.assertIn("2 registros",cobertura)
        self.assertIn("/123/2026/",itens[0]["Link"])

    def test_preferencial_csv(self):
        from unittest.mock import patch
        item={"ID controle":"a","Data":"01/12/2026","Score":2}
        with patch("controle.coletar_tcu_csv",return_value=([item],"CSV ok")) as csv_fn, patch("controle.coletar_tcu") as api:
            rows,erros,cobertura=controle.coletar_tcu_preferencial(D,D)
            self.assertEqual(rows,[item])
            self.assertFalse(erros)
            self.assertIn("CSV ok",cobertura)
            api.assert_not_called()

    def test_preferencial_fallback(self):
        from unittest.mock import patch
        with patch("controle.coletar_tcu_csv",side_effect=controle.ErroControle("HTTP 503")), patch("controle.coletar_tcu",return_value=([],["HTTP 429"],"API parcial")) as api:
            rows,erros,cobertura=controle.coletar_tcu_preferencial(D,D)
            self.assertEqual(rows,[])
            self.assertEqual(len(erros),2)
            self.assertIn("API parcial",cobertura)
            api.assert_called_once()

    def test_pdf_cgu_rota_publica(self):
        from unittest.mock import patch
        url=controle.url_pdf_cgu("1168801")
        self.assertEqual(url,"https://eaud.cgu.gov.br/relatorios/download/1168801")
        with patch("controle.baixar",return_value=b"%PDF-teste") as baixar, patch("controle.extrair_pdf",side_effect=[("Capa",12),("Trecho",12)]):
            self.assertEqual(controle.ler_pdf_cgu(url,3,4),("Capa","Trecho",12))
            baixar.assert_called_once_with(url,controle.MAX_PDF,None)
        for invalido in ("https://eaud.cgu.gov.br/relatorios/download/123?x=1","https://eaud.cgu.gov.br.exemplo.com/relatorios/download/123","https://eaud.cgu.gov.br/api/auth/tarefa"):
            with self.assertRaises(controle.ErroControle):
                controle.ler_pdf_cgu(invalido)
