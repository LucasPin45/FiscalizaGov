# Validação da interface
Os testes AppTest executam as telas reais do Streamlit sem chaves reais e com respostas externas simuladas. Verificam login, carregamento das abas, criação de caso na Central e consulta legislativa. Não equivalem à validação do servidor Streamlit Cloud nem de suas credenciais.

## Verificação em produção
1. No painel Streamlit, confirme o repositório LucasPin45/FiscalizaGov, branch main e arquivo fiscalizagov.py.
2. Acesse pelo navegador e autentique-se. Se não abrir, consulte Manage app / Logs, sem divulgar segredos.
3. Na Central, consulte TCU e CGU. Confira os avisos de cobertura e abra um documento oficial.
4. Adicione um registro ao caderno e exporte o backup. A restauração é manual.
5. Na aba Câmara, faça uma consulta pública e abra detalhes.
6. Se for necessário rodar o radar da versão atual, use Actions > FiscalizaGov - Piloto OpenAI > Run workflow > main > radar. Até cinco chamadas pagas. Evite repetir a execução se outra estiver em andamento.
