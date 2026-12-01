import datetime as dt
import unittest
import caderno as c

class TestCaderno(unittest.TestCase):
    def test_evidencia_versoes(self):
        x=c.novo("Caso")
        e={"fonte":"TCU","ID controle":"123","Título":"Acórdão","Link":"https://tcu.gov.br/"}
        self.assertTrue(c.anexar(x,e))
        self.assertFalse(c.anexar(x,e))
        e["Sumário"]="Novo trecho"
        self.assertTrue(c.anexar(x,e))
        self.assertEqual(x["evidencias"][0]["id"],x["evidencias"][1]["id"])
        self.assertNotEqual(x["evidencias"][0]["versao"],x["evidencias"][1]["versao"])

    def test_backup(self):
        x=c.novo("Texto privado")
        raw=c.exportar([x],"senha teste 12345")
        self.assertNotIn(b"Texto privado",raw)
        self.assertEqual(c.importar(raw,"senha teste 12345"),[x])
        with self.assertRaises(ValueError):
            c.importar(raw,"outra senha 12345")
        with self.assertRaises(ValueError):
            c.importar(raw[:-5],"senha teste 12345")

    def test_prazo(self):
        x=c.novo("Caso")
        c.atualizar(x,{"prazo":"2026-12-01","estado":"Aguardando resposta"})
        self.assertIn("vencido",c.prazo_status(x,dt.date(2026,12,2)))
        c.atualizar(x,{"estado":"Encerrado"})
        self.assertEqual(c.prazo_status(x,dt.date(2026,12,2)),"Sem prazo ativo")
        with self.assertRaises(ValueError):
            c.atualizar(x,{"prazo":"2026-13-01"})

    def test_mesclar(self):
        a=c.novo("Caso")
        b=dict(a,titulo="Versão diferente")
        combinado,conflitos=c.mesclar([a],[b])
        self.assertEqual(combinado,[a])
        self.assertEqual(conflitos,1)

    def test_links(self):
        self.assertFalse(c.link_seguro("javascript:alert(1)"))
        self.assertFalse(c.link_seguro("https://a:b@tcu.gov.br/"))
        self.assertTrue(c.link_seguro("https://tcu.gov.br/"))
