import io
import unittest
from docx import Document
import central_inteligencia as c
import segredos

class TestCentral(unittest.TestCase):
    def test_id_estavel(self):
        self.assertEqual(c.identificador({"a":1,"b":2}), c.identificador({"b":2,"a":1}))
        self.assertNotEqual(c.identificador({"a":1}), c.identificador({"a":2}))

    def test_exportacao(self):
        item = {"fonte":"PNCP","Órgão":"Órgão exemplo","Link":"https://pncp.gov.br/"}
        doc = Document(io.BytesIO(c.docx_minuta(item,"Minuta exemplo")))
        texto = "\n".join(p.text for p in doc.paragraphs)
        self.assertIn("Minuta exemplo", texto)
        self.assertIn("Não protocolar", texto)
        self.assertIn("Órgão exemplo", c.pacote(item))

    def test_links(self):
        self.assertTrue(c.link_valido("https://pncp.gov.br/"))
        self.assertFalse(c.link_valido("javascript:alert(1)"))
        self.assertFalse(c.link_valido("https://user:secret@pncp.gov.br"))

    def test_segredos(self):
        self.assertEqual(segredos.valor("OPENAI_API_KEY",{"auth":{"OPENAI_API_KEY":"x"}},{}),"x")
        self.assertEqual(segredos.valor("INLABS_EMAIL",{},{}),"")
