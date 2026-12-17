import unittest
import triagem_controle as t

class TestTriagemControle(unittest.TestCase):
    def test_contexto_negativo(self):
        item={"Decisão (trecho)":"Não foi constatado superfaturamento. Valor contratado R$ 1.000.000,00."}
        ev,vs=t.classificar(item)
        self.assertIn("Sobrepreço e superfaturamento",[x["tema"] for x in ev])
        self.assertIn("Não foi constatado",ev[0]["trecho"])
        self.assertEqual(vs[0]["valor"],"R$ 1.000.000,00")

    def test_metadados(self):
        self.assertEqual(t.classificar({"Título":"Auditoria sobre superfaturamento de R$ 10 milhões"}),([],[]))

    def test_pdf_cgu(self):
        ev,_=t.classificar({"Trecho PDF CGU":"[Página PDF 3] Recomendação de ressarcimento."})
        self.assertEqual(ev[0]["campo"],"Trecho PDF CGU")

    def test_trecho_longo(self):
        x="A"*3000+" Não houve superfaturamento. "+"B"*3000
        y=t.trecho_decisao(x)
        self.assertLessEqual(len(y),2400)
        self.assertIn("Não houve superfaturamento",y)
        self.assertIn("[…]",y)
        self.assertEqual(t.trecho_decisao("Texto curto"),"Texto curto")
