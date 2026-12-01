# Central de inteligência
A aba consolida os achados DOU já filtrados e consultas PNCP solicitadas manualmente.
Sem chave OpenAI no Streamlit, exporta contexto para análise externa. Com a chave,
permite até cinco chamadas manuais por sessão, com exportação DOCX preliminar.
Não há persistência das análises nem protocolo automático. O limite por sessão
não é um teto global de gastos. A agenda do GitHub permanece separada.
Para ativar INLABS e OpenAI no aplicativo, configure no painel privado de Secrets
do Streamlit as chaves INLABS_EMAIL, INLABS_PASSWORD e OPENAI_API_KEY, na raiz ou em [auth].
Nunca cole valores no repositório. Não é necessário duplicar secrets no GitHub.
Os testes de código não utilizam credenciais nem geram cobranças.
