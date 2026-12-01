import datetime as dt
from pathlib import Path
import tempfile
import unittest
from historico_alertas import Historico

class TestHistorico(unittest.TestCase):
    def test_persistencia_e_versao(self):
        with tempfile.TemporaryDirectory() as d:
            f=Path(d)/"registro.json"
            h=Historico(f,"segredo de teste",dt.date(2026,12,1))
            item={"fonte":"TCU","Título":"Documento teste","Score":1}
            self.assertFalse(h.enviado(item,"documento"))
            h.registrar(item,"documento")
            self.assertNotIn("Documento teste",f.read_text())
            self.assertNotIn("segredo",f.read_text())
            h2=Historico(f,"segredo de teste",dt.date(2026,12,2))
            self.assertTrue(h2.enviado(dict(item,Score=2),"documento"))
            self.assertFalse(h2.enviado(dict(item,Título="Atualizado"),"documento"))
            self.assertFalse(h2.enviado(item,"noticia"))
            h3=Historico(f,"segredo de teste",dt.date(2027,1,5))
            self.assertFalse(h3.enviado(item,"documento"))

    def test_corrompido(self):
        with tempfile.TemporaryDirectory() as d:
            f=Path(d)/"registro.json"
            f.write_text("inválido")
            h=Historico(f,"segredo de teste")
            self.assertTrue(h.aviso)
