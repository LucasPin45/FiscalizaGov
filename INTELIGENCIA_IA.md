# FiscalizaGov — piloto OpenAI

1. Configure o secret OPENAI_API_KEY no GitHub Actions; não cole a chave no código.
2. O primeiro push à branch principal que altera o workflow executa os testes, um teste real de conexão e, se bem-sucedido, o radar. Em Actions > FiscalizaGov - Piloto OpenAI, use Run workflow para testes adicionais.
3. Se funcionar, execute modo radar. Reutiliza os secrets TELEGRAM_BOT_TOKEN e TELEGRAM_CHAT_ID. Confira se o chat é privado antes de rodar.
4. O radar lê DOU e PNCP de uma data (por padrão, DOU de hoje e PNCP do último dia útil anterior), seleciona até cinco achados por execução e entrega análises preliminares pelo Telegram. A coleta pode ser parcial; nenhuma falha significa ausência de achados.
5. Agenda diária às 8h de Brasília (GitHub Actions pode atrasar); não há escrita no repositório nem pesquisa web pela IA. Os textos não são impressos nos logs. O modelo recebe apenas campos selecionados de registros públicos; documentos/nomes de fornecedores não são encaminhados diretamente. A opção store=false não equivale a garantia de retenção zero.
6. O modelo gpt-6-luna utiliza Responses API, esforço none, sem ferramentas extras e com saída limitada a 1200 tokens por análise. Não há retries pagos automáticos. Cada execução do radar permite até 5 chamadas; múltiplas execuções podem aumentar o custo; a agenda dispara uma execução diária, e a implantação acrescenta uma chamada sintética. O teste usa 1 chamada de até 32 tokens de saída. Consulte o consumo em https://platform.openai.com/usage; não é um teto monetário global. Não publique dossiês, minutas ou tokens no repositório público.
7. Minutas exigem revisão humana, conferência de legislação, competência, documentos originais e possíveis explicações alternativas. O piloto não verifica legislação vigente nem pesquisa fontes complementares.
8. Testes simulados: python -m unittest discover -s tests -v. Não consomem créditos.

Próximas etapas: cruzamento persistente, TCU/CGU e imprensa, verificação jurídica e histórico privado, integração Streamlit e validação da agenda.
