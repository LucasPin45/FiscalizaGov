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

if __name__ == "__main__":
    unittest.main()
