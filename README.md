# Consultas-SPI

App Flask de consultas NOC com interface em formato de chat. Permite consultar sites e a escala de técnicos a partir de dados em PostgreSQL, atualizar a base com upload de planilhas Excel (.xlsx) e analisar alarmes com IA (Gemini). Inclui área administrativa e registro de sugestões dos usuários.

## Stack

- Python · Flask · Gunicorn
- PostgreSQL (psycopg2, via `DATABASE_URL`)
- Pandas · openpyxl (leitura de planilhas Excel)
- google-generativeai (Gemini) · thefuzz (busca aproximada)
- Templates HTML em `templates/`

## Como rodar

```bash
pip install -r requirements.txt
python main.py
```

É necessário configurar a variável de ambiente `DATABASE_URL` com a conexão do PostgreSQL e a chave da API do Gemini (`GEMINI_API_KEY`).
