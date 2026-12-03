"""Diagnóstico limitado da rota pública CGU. Não imprime conteúdo de relatórios."""
import datetime as dt
import controle

def main():
    hoje=dt.date.today()
    itens,erros,cobertura=controle.coletar_cgu(hoje-dt.timedelta(days=90),hoje)
    print(cobertura)
    if erros:
        print("; ".join(erros))
        return 1
    ok=0
    for item in itens[:3]:
        try:
            _,_,total=controle.ler_pdf_cgu(controle.url_pdf_cgu(item["ID controle"]),1,1)
            print("Candidato retornou PDF com texto extraível:",total,"páginas. Identidade NÃO verificada.")
            ok+=1
        except controle.ErroControle as e:
            print("Candidato não validado:",e)
    print("Candidatos lidos:",ok,"de",min(3,len(itens)))
    return int(ok==0)

if __name__=="__main__":
    raise SystemExit(main())
