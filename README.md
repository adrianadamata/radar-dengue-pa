# Radar da Dengue - Pará

Projeto de estágio - Curso Técnico em Informática Integrado ao Ensino Médio - IFPA

## Descrição

Sistema de Data Warehouse para análise epidemiológica de casos de Dengue
no estado do Pará, integrando dados do DATASUS (SINAN) e InfoDengue (FIOCRUZ).

## Estrutura

- `ddl_radar_dengue.sql` — Script de criação do banco (Star Schema)
- `etl_radar_dengue.py` — Pipeline ETL que coleta dados e gera o SQL de carga
- `carga_dados_dengue.sql` — Gerado automaticamente pelo ETL

## Como executar

```bash
# 1. Criar ambiente virtual e instalar dependências
py -3.12 -m venv venv
source venv/Scripts/activate   # Git Bash no Windows
pip install pysus pandas requests numpy

# 2. Criar o banco no MySQL
mysql -u root -p < ddl_radar_dengue.sql

# 3. Rodar o ETL
python etl_radar_dengue.py

# 4. Carregar os dados
mysql -u root -p radar_dengue_pa < carga_dados_dengue.sql
```

## Tecnologias

- Python 3.12
- MySQL 8
- PySUS (DATASUS)
- API InfoDengue
- API IBGE

## Equipe

- Marcos Emanuel de Souza, Filipi Sousa, Leadna de Paula, Leandro Oliveira, Andressa Santos, Maycon André e Antônio Keven dos Santos;
- Professora orientadora: Adriana da Mata
