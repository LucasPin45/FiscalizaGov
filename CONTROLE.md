# Controle externo e interno
- TCU: API oficial recupera-acordaos. Consulta limitada a cinco lotes de 100 registros; a documentação não garante ordenação nem cobertura completa. Data da sessão não equivale a publicação. Sumário não equivale ao dispositivo ou inteiro teor.
- CGU: índice mensal oficial Auditorias.csv; a última data de publicação do arquivo é exibida. O e-Aud disponibiliza o documento integral; sua API autenticada não é pressuposta como pública.
- Central: botão TCU/CGU, janelas de 7/30/90 dias. Abre os links oficiais disponíveis e permite anexar até 15 MB de PDF público, extrair até cinco páginas (recorte limitado a 3300 caracteres) e gerar minuta. PDF digitalizado não tem OCR nesta fase. Metadados sem texto não habilitam geração automática de minuta.
- Radar: consulta os dois órgãos em janela de dois dias, dentro do limite total de cinco registros. Títulos sem sumário geram aviso documental, sem chamada paga. Sem persistência, um registro pode reaparecer. TCU pode incluir processos de outros Poderes/entes: confirmar vínculo com Executivo federal e competência antes de fiscalizar.
- Não confundir alegações, achados, determinações, recomendações e decisões definitivas. A IA não verifica legislação vigente nem recursos nesta etapa.
- Diagnóstico de conectividade sem IA: python controle.py. Não imprime documentos nem credenciais.

Alternativa TCU: CSV anual oficial, importação manual na Central e diagnóstico de download separado. A API 429 não é repetida na mesma consulta. CSV pode exceder o limite de upload do Streamlit. A rotina de diagnóstico lê o arquivo sem gravar documentos no GitHub. A CGU exibe o ID da tarefa e o portal e-Aud, sem presumir um link direto. Não há acompanhamento automático de cumprimento de decisões nesta versão.
