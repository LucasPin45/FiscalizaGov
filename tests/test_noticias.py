import datetime as dt
import unittest
import noticias

D = dt.datetime(2026,12,1,12,tzinfo=noticias.BR)
F = ("Teste","MPF","mpf.mp.br","https://www.mpf.mp.br/feed")
def rss(link="https://www.mpf.mp.br/noticia?utm_source=x", date="Tue, 01 Dec 2026 10:00:00 -0300"):
    return f"""<rss version="2.0"><channel><item><title>MPF apura contratação federal</title><link>{link}</link><pubDate>{date}</pubDate><description>Apuração de licitação</description></item></channel></rss>""".encode()

class TestNoticias(unittest.TestCase):
    def test_rss(self):
        itens,status=noticias.ler_feed(rss(),F,D-dt.timedelta(days=1),D)
        self.assertEqual(len(itens),1)
        self.assertEqual(itens[0]["Link"],"https://www.mpf.mp.br/noticia")
        self.assertIn("estágio processual",itens[0]["Tipo de evidência"])
        self.assertIn("1 selecionadas",status)

    def test_antigo(self):
        itens,status=noticias.ler_feed(rss(date="Sun, 29 Nov 2026 10:00:00 -0300"),F,D-dt.timedelta(days=1),D)
        self.assertEqual(itens,[])
        self.assertIn("sem atualização",status)

    def test_link_falso(self):
        with self.assertRaises(noticias.ErroNoticias):
            noticias.ler_feed(rss(link="https://mpf.mp.br.example.com/noticia"),F,D-dt.timedelta(days=1),D)

    def test_data_sem_fuso(self):
        self.assertIsNone(noticias.data_publicacao("2026-12-01T12:00:00"))

    def test_xml_nao_valido(self):
        with self.assertRaises(noticias.ErroNoticias):
            noticias.ler_feed(b"<html/>",F,D-dt.timedelta(days=1),D)

    def test_cruzamento(self):
        n={"Título":"Contrato federal com 12.345.678/0001-99"}
        d={"Objeto":"Fornecedor 12.345.678/0001-99","Link":"https://pncp.gov.br/"}
        self.assertEqual(len(noticias.cruzar(n,[d])),1)
        self.assertEqual(noticias.cruzar(n,[{"Título":"Contrato federal","Link":"https://pncp.gov.br/"}]),[])
