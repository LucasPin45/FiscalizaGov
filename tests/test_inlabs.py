import datetime as dt
import io
import unittest
import zipfile
from unittest.mock import patch
import inlabs
import dou

DATA = dt.date(2026, 12, 1)

def pacote(xml):
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w") as z:
        z.writestr("materia.xml", xml)
    return b.getvalue()

XML = """<xml><article id="123" pubDate="01/12/2026" pubName="DO1" artType="Portaria" artCategory="Ministério X" numberPage="3" pdfPage="https://pesquisa.in.gov.br/imprensa/jsp/visualiza/index.jsp?pagina=3"><body><Identifica>PORTARIA 1</Identifica><Ementa>Regulamenta</Ementa><Texto><![CDATA[<p>Texto do ato.</p>]]></Texto></body></article></xml>"""

class TestInlabs(unittest.TestCase):
    def test_parse(self):
        r = inlabs.ler_zip(pacote(XML), DATA, "do1")[0]
        self.assertEqual(r["Título"], "PORTARIA 1")
        self.assertEqual(r["ID matéria"], "123")
        self.assertIn("Texto do ato.", r["Ementa/Resumo"])
        self.assertTrue(r["Link"].startswith("https://pesquisa.in.gov.br/"))

    def test_wrong_date(self):
        with self.assertRaises(inlabs.ErroInlabs):
            inlabs.ler_zip(pacote(XML), dt.date(2026, 11, 30), "do1")

    def test_html_not_zip(self):
        with self.assertRaises(inlabs.ErroInlabs):
            inlabs.ler_zip(b"<html>login</html>", DATA, "do1")

    def test_listagem(self):
        p = inlabs.ListaArquivos()
        p.feed('<a href="index.php?p=2026-12-01&amp;dl=2026-12-01-DO1.zip">XML</a>')
        self.assertEqual(p.nomes, {"2026-12-01-DO1.zip"})

    def test_primary(self):
        with patch.dict("os.environ", {"INLABS_EMAIL":"fake","INLABS_PASSWORD":"fake"}), patch("inlabs.Cliente") as c:
            c.return_value.baixar.return_value = inlabs.ler_zip(pacote(XML), DATA, "do1")
            with patch("dou._baixar_secao") as portal:
                df, erros = dou.coletar_dou(DATA, ["do1"])
                self.assertEqual(len(df), 1)
                self.assertEqual(erros, [])
                portal.assert_not_called()

class _Resp:
    def __init__(self, status=200, corpo=b"", cookies=None):
        self.status_code = status
        self._corpo = corpo
    def iter_content(self, n):
        yield self._corpo
    def __enter__(self):
        return self
    def __exit__(self, *a):
        return False


class _Sessao:
    """Sessão falsa: respostas de login e de download em fila."""
    def __init__(self, logins, downloads):
        self.logins, self.downloads = list(logins), list(downloads)
        self.cookies = {}
        self.n_login = 0
    def post(self, *a, **k):
        self.n_login += 1
        status, cookie = self.logins.pop(0)
        if cookie:
            self.cookies["inlabs_session_cookie"] = "x"
        else:
            self.cookies.pop("inlabs_session_cookie", None)
        return _Resp(status)
    def get(self, *a, **k):
        return self.downloads.pop(0)


class TestResiliencia(unittest.TestCase):
    def test_login_repete_ate_conseguir(self):
        s = _Sessao([(200, False), (200, False), (302, True)], [])
        with patch("inlabs.time.sleep"):
            inlabs.Cliente("a", "b", session=s).login()
        self.assertEqual(s.n_login, 3)

    def test_login_esgota_tentativas(self):
        s = _Sessao([(200, False)] * 3, [])
        with patch("inlabs.time.sleep"), self.assertRaisesRegex(inlabs.ErroInlabs, "recusado"):
            inlabs.Cliente("a", "b", session=s).login()
        self.assertEqual(s.n_login, 3)

    def test_download_302_faz_novo_login_e_conclui(self):
        s = _Sessao([(302, True)], [_Resp(302), _Resp(200, pacote(XML))])
        with patch("inlabs.time.sleep"):
            r = inlabs.Cliente("a", "b", session=s).baixar(DATA, "do1")
        self.assertEqual(r[0]["ID matéria"], "123")
        self.assertEqual(s.n_login, 1)

    def test_download_302_duas_vezes_falha_sem_laco(self):
        s = _Sessao([(302, True)], [_Resp(302), _Resp(302)])
        with patch("inlabs.time.sleep"), self.assertRaisesRegex(inlabs.ErroInlabs, "HTTP 302"):
            inlabs.Cliente("a", "b", session=s).baixar(DATA, "do1")
        self.assertEqual(s.n_login, 1)


if __name__ == "__main__":
    unittest.main()
