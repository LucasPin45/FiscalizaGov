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

    def test_g1_data_utc_com_menos_zero(self):
        d = noticias.data_publicacao("Fri, 04 Dec 2026 14:11:50 -0000")
        self.assertEqual(d.isoformat(), "2026-12-04T11:11:50-03:00")
        self.assertIsNone(noticias.data_publicacao("Fri, 04 Dec 2026 14:11:50"))   # sem fuso nenhum: segue descartada

    def test_folha_link_do_redirecionador(self):
        real = "https://www1.folha.uol.com.br/poder/2026/12/materia.shtml"
        url = "https://redir.folha.com.br/redir/online/poder/rss091/*" + real
        self.assertEqual(noticias.link_original(url, "folha.uol.com.br"), real)
        # o destino também passa pela checagem de domínio: redirecionador para site de terceiros é recusado
        self.assertEqual(noticias.link_original("https://redir.folha.com.br/redir/x/*https://exemplo.com/a", "folha.uol.com.br"), "")
        self.assertEqual(noticias.link_original("https://redir.folha.com.br/redir/x", "folha.uol.com.br"), "")

    def test_folha_feed_completo(self):
        raw = ('<rss version="0.91"><channel><item><title>Governo federal revisa contrato</title>'
               '<link>https://redir.folha.com.br/redir/online/poder/rss091/*https://www1.folha.uol.com.br/poder/2026/12/a.shtml</link>'
               '<description>Licitação do ministério</description><pubDate>01 Dec 2026 10:00:00 -0300</pubDate></item></channel></rss>').encode()
        fonte = ("Folha — Poder", "Imprensa", "folha.uol.com.br", "x")
        itens, _ = noticias.ler_feed(raw, fonte, D - dt.timedelta(days=1), D)
        self.assertEqual([i["Link"] for i in itens], ["https://www1.folha.uol.com.br/poder/2026/12/a.shtml"])

    def test_fontes_sem_mpf_e_aviso(self):
        self.assertFalse([f for f in noticias.FONTES if f[1] == "MPF"])
        self.assertIn("suspensa", noticias.AVISO_MPF)

    def test_xml_nao_valido(self):
        with self.assertRaises(noticias.ErroNoticias):
            noticias.ler_feed(b"<html/>",F,D-dt.timedelta(days=1),D)

    def test_cruzamento(self):
        n={"Título":"Contrato federal com 12.345.678/0001-99"}
        d={"Objeto":"Fornecedor 12.345.678/0001-99","Link":"https://pncp.gov.br/"}
        self.assertEqual(len(noticias.cruzar(n,[d])),1)
        self.assertEqual(noticias.cruzar(n,[{"Título":"Contrato federal","Link":"https://pncp.gov.br/"}]),[])
