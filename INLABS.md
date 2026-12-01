# DOU por INLABS

O coletor prefere o ZIP/XML oficial quando os secrets INLABS_EMAIL e INLABS_PASSWORD
estão disponíveis. Cadastre-se em https://inlabs.in.gov.br/ e coloque os valores somente
nos secrets do GitHub Actions. Nunca no código. Sem credenciais, continua usando a
rota anterior. Se o INLABS falhar, tenta o portal; falhas de ambas as fontes ficam
explícitas. 404 no INLABS não é assumido como ausência de publicação: pode ser
arquivo ainda indisponível. Links pdfPage apontam à página do DOU, não necessariamente
à matéria individual. O radar encaminha ao modelo apenas um recorte do conteúdo.
Sem IA, envia alertas convencionais e registra falha de análise. Os workflows
já existentes recebem os dois secrets. A interface Streamlit precisa de variáveis
de ambiente separadas se desejar consultar o INLABS diretamente.
Não foi implantado cache persistente nesta etapa.
