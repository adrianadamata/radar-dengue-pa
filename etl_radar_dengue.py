"""
================================================================================
  PROJETO: Radar da Dengue - Pará
  SCRIPT:  etl_radar_dengue.py  (compatível com PySUS 2.1+)
  OBJETIVO:
      Realizar o processo de ETL (Extract, Transform, Load) coletando dados
      de duas fontes públicas (DATASUS/SINAN via PySUS e InfoDengue via API REST),
      processando-os com pandas e gerando um arquivo .sql com comandos
      INSERT INTO para popular um Data Warehouse em Star Schema (MySQL).

  IMPORTANTE — MUDANÇA NA API DO PYSUS:
      O PySUS sofreu uma reformulação na versão 2.0. Agora a maneira correta
      de baixar dados do SINAN é:

          from pysus import sinan
          df = sinan(disease="deng", year=2024)

      A API antiga (pysus.online_data.SINAN.download) foi removida.
================================================================================
"""

# ──────────────────────────────────────────────────────────────────────────────
#  IMPORTS
# ──────────────────────────────────────────────────────────────────────────────
import os
import sys
import time
import logging
import requests
import pandas as pd
import numpy as np
from datetime import datetime

# ► NOVA API do PySUS 2.x
# A função sinan() de alto nível baixa, descompacta e devolve já como DataFrame.
from pysus import sinan


# ──────────────────────────────────────────────────────────────────────────────
#  LOGGING
# ──────────────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("RadarDengue")


# ──────────────────────────────────────────────────────────────────────────────
#  PARÂMETROS GERAIS DO PIPELINE
# ──────────────────────────────────────────────────────────────────────────────
UF_ALVO = "PA"                       # Estado-alvo: Pará
ANOS_COLETA = [2023, 2024, 2025]     # Anos do SINAN (2026 ainda em coleta)
ARQUIVO_SQL_SAIDA = "carga_dados_dengue.sql"

# Endpoint da API pública do InfoDengue.
URL_INFODENGUE = "https://info.dengue.mat.br/api/alertcity"

# Janela temporal do InfoDengue (mais atualizado que o SINAN — chega quase
# em tempo real, geralmente com defasagem de apenas 1-2 semanas).
SE_INICIO, ANO_INICIO = 1, 2023
SE_FIM,    ANO_FIM    = 52, 2026


# ──────────────────────────────────────────────────────────────────────────────
#  UTILITÁRIO: formatação segura de valores para SQL
# ──────────────────────────────────────────────────────────────────────────────
def sql_val(valor):
    """Converte um valor Python em sua representação SQL segura.
    Trata NaN/NaT/None como NULL, escapa aspas e formata datas."""
    if valor is None:
        return "NULL"
    try:
        if pd.isna(valor):
            return "NULL"
    except (TypeError, ValueError):
        pass

    if isinstance(valor, (pd.Timestamp, datetime)):
        return f"'{valor.strftime('%Y-%m-%d')}'"

    if isinstance(valor, (int, float, np.integer, np.floating)):
        if isinstance(valor, (float, np.floating)) and float(valor).is_integer():
            return str(int(valor))
        return str(valor)

    texto = str(valor).strip().replace("'", "''")
    return f"'{texto}'"


# ──────────────────────────────────────────────────────────────────────────────
#  UTILITÁRIO: gera INSERT INTO ... VALUES (...),(...);
# ──────────────────────────────────────────────────────────────────────────────
def gerar_insert_multiplo(tabela, colunas, linhas, tamanho_lote=500):
    if not linhas:
        return f"-- (sem dados para {tabela})\n"

    saida = []
    cols_sql = ", ".join(colunas)
    for i in range(0, len(linhas), tamanho_lote):
        lote = linhas[i:i + tamanho_lote]
        values_sql = ",\n  ".join(
            "(" + ", ".join(sql_val(c) for c in linha) + ")"
            for linha in lote
        )
        saida.append(
            f"INSERT INTO {tabela} ({cols_sql}) VALUES\n  {values_sql};\n"
        )
    return "\n".join(saida)


# ══════════════════════════════════════════════════════════════════════════════
#  ETAPA 1 — EXTRAÇÃO DOS MICRODADOS DO DATASUS/SINAN VIA PySUS (API NOVA)
# ══════════════════════════════════════════════════════════════════════════════
def extrair_datasus(uf, anos):
    """
    Usa a função de alto nível sinan() do PySUS 2.x.
        df = sinan(disease="deng", year=[2023, 2024])

    Usamos os nomes REAIS das colunas do SINAN:
      - ID_MUNICIP (e não ID_MUNICP — era erro na especificação)
      - NU_IDADE_N (campo codificado de idade; decodificamos abaixo)
    """
    log.info("Iniciando extração DATASUS/SINAN para %s, anos %s", uf, anos)

    # Lista oficial de colunas do SINAN-DENG que vamos usar.
    COLS_SINAN = [
        "NU_IDADE_N", "CS_SEXO", "ID_MUNICIP", "SG_UF",
        "DT_NOTIFIC", "DT_SIN_PRI", "SEM_NOT", "NU_ANO",
        "CLASSI_FIN", "CRITERIO", "EVOLUCAO", "HOSPITALIZ",
        "SOROTIPO", "RESUL_NS1", "RESUL_SORO",
    ]

    try:
        log.info("Baixando SINAN-DENG (anos: %s) — pode demorar ...", anos)

        # ► Baixamos UM ANO POR VEZ para tolerar falhas.
        # Anos antigos (estáveis) sempre funcionam; anos recentes podem não
        # estar disponíveis no FTP ainda. Esse padrão evita que um ano novo
        # quebre todo o pipeline.
        dataframes_por_ano = []
        for ano in anos:
            try:
                log.info("  → Tentando ano %d ...", ano)
                df_ano = sinan(disease="deng", year=ano)
                log.info("    ✓ Ano %d: %d linhas baixadas", ano, len(df_ano))
                dataframes_por_ano.append(df_ano)
            except Exception as erro_ano:
                # Pega quaisquer erros (rede, arquivo inexistente, formato
                # ainda preliminar). Loga e continua para o próximo ano.
                log.warning("    ✗ Ano %d indisponível: %s", ano, erro_ano)
                log.warning("      (Dados de anos recentes ficam disponíveis "
                            "no FTP do DATASUS com defasagem de 6-12 meses.)")

        if not dataframes_por_ano:
            log.error("Nenhum ano pôde ser baixado do SINAN.")
            return pd.DataFrame(columns=COLS_SINAN)

        df_sinan = pd.concat(dataframes_por_ano, ignore_index=True)
        log.info("Download bruto: %d linhas, %d colunas",
                 len(df_sinan), len(df_sinan.columns))
    except Exception as e:
        log.error("Falha no download do SINAN: %s", e)
        return pd.DataFrame(columns=COLS_SINAN)

    # Filtra UF=15 (Pará).
    if "SG_UF" in df_sinan.columns:
        df_sinan = df_sinan[
            df_sinan["SG_UF"].astype(str).isin(["15", "15.0", uf])
        ].copy()
        log.info("Após filtro UF=%s: %d linhas", uf, len(df_sinan))

    # Mantém apenas as colunas que nos interessam.
    cols_existentes = [c for c in COLS_SINAN if c in df_sinan.columns]
    df_sinan = df_sinan[cols_existentes].copy()

    # ── Conversões de tipo ──
    for col_data in ("DT_NOTIFIC", "DT_SIN_PRI"):
        if col_data in df_sinan.columns:
            df_sinan[col_data] = pd.to_datetime(
                df_sinan[col_data], errors="coerce"
            )

    # NU_IDADE_N é um campo codificado:
    #   '4XXX' = XXX anos    (ex: 4030 = 30 anos)
    #   '3XXX' = XXX meses   → arredondamos para 0 anos
    #   '2XXX' = XXX dias    → arredondamos para 0 anos
    #   '1XXX' = XXX horas   → arredondamos para 0 anos
    if "NU_IDADE_N" in df_sinan.columns:
        def decodificar_idade(valor):
            if pd.isna(valor):
                return np.nan
            try:
                texto = str(valor).strip().split(".")[0]
                if len(texto) < 2:
                    return np.nan
                return int(texto[1:]) if texto[0] == "4" else 0
            except (ValueError, TypeError):
                return np.nan

        df_sinan["NU_IDADE_N"] = df_sinan["NU_IDADE_N"].apply(decodificar_idade)

    log.info("DATASUS consolidado: %d linhas, %d colunas",
             len(df_sinan), len(df_sinan.columns))
    return df_sinan

    log.info("DATASUS consolidado: %d linhas, %d colunas",
             len(df_sinan), len(df_sinan.columns))
    return df_sinan


# ══════════════════════════════════════════════════════════════════════════════
#  ETAPA 2 — EXTRAÇÃO DA API DO INFODENGUE
# ══════════════════════════════════════════════════════════════════════════════
def buscar_municipios_ibge(uf):
    """
    Consulta a API pública do IBGE para obter a lista de municípios da UF
    com seus códigos completos de 7 dígitos (incluindo o dígito verificador).

    Retorna: dict { '150140' (6 dígitos) → '1501402' (7 dígitos) }

    Documentação: https://servicodados.ibge.gov.br/api/docs/localidades
    """
    log.info("Buscando municípios do IBGE para UF=%s ...", uf)
    url = f"https://servicodados.ibge.gov.br/api/v1/localidades/estados/{uf}/municipios"

    try:
        r = requests.get(url, timeout=30)
        r.raise_for_status()
        municipios = r.json()
    except Exception as e:
        log.error("Falha ao buscar municípios do IBGE: %s", e)
        return {}

    # O IBGE retorna o código completo (7 dígitos). Indexamos pelos primeiros 6
    # para conseguirmos casar com o ID_MUNICIP do SINAN (que tem 6 dígitos).
    mapa = {}
    for m in municipios:
        cod7 = str(m["id"])             # ex: '1501402'
        cod6 = cod7[:6]                 # ex: '150140'
        mapa[cod6] = {
            "cod7": cod7,
            "nome": m["nome"],
        }

    log.info("  → %d municípios encontrados no IBGE", len(mapa))
    return mapa


def listar_municipios_pa(df_sinan, mapa_ibge):
    """
    Cruza os códigos de 6 dígitos do SINAN com a tabela oficial do IBGE
    para obter os códigos completos de 7 dígitos (com DV) que o InfoDengue
    espera.
    """
    municipios_completos = []

    if "ID_MUNICIP" in df_sinan.columns and not df_sinan.empty:
        codigos_sinan = set()
        for cod in df_sinan["ID_MUNICIP"].dropna().unique():
            try:
                cod_str = str(int(float(cod))).zfill(6)
                codigos_sinan.add(cod_str)
            except (ValueError, TypeError):
                continue

        # Cruza com o IBGE para pegar o código de 7 dígitos
        for cod6 in codigos_sinan:
            if cod6 in mapa_ibge:
                municipios_completos.append(mapa_ibge[cod6]["cod7"])
            else:
                log.debug("Município %s do SINAN não achado no IBGE", cod6)

    # Se nada bateu (SINAN vazio ou sem ID_MUNICIP), usa todos do IBGE.
    if not municipios_completos and mapa_ibge:
        log.warning("Nenhum município veio do SINAN — usando todos do IBGE.")
        municipios_completos = [v["cod7"] for v in mapa_ibge.values()]

    log.info("Municípios para consulta no InfoDengue: %d",
             len(municipios_completos))
    return sorted(municipios_completos)


def extrair_infodengue(codigos_ibge7):
    """
    Consulta a API do InfoDengue para cada município (código IBGE 7 dígitos).
    """
    log.info("Iniciando coleta InfoDengue para %d municípios",
             len(codigos_ibge7))

    todos = []
    for i, geocode in enumerate(codigos_ibge7, start=1):
        params = {
            "geocode":  geocode,
            "disease":  "dengue",
            "format":   "json",
            "ew_start": SE_INICIO,
            "ew_end":   SE_FIM,
            "ey_start": ANO_INICIO,
            "ey_end":   ANO_FIM,
        }

        try:
            r = requests.get(URL_INFODENGUE, params=params, timeout=30)
            if r.status_code != 200:
                log.warning("  [%d/%d] %s → HTTP %s",
                            i, len(codigos_ibge7), geocode, r.status_code)
                continue

            dados = r.json()
            if not dados:
                continue

            df_mun = pd.DataFrame(dados)
            df_mun["municipio_geocodigo"] = geocode
            todos.append(df_mun)

            log.info("  [%d/%d] %s → %d semanas",
                     i, len(codigos_ibge7), geocode, len(df_mun))
            time.sleep(0.2)

        except Exception as e:
            log.warning("  [%d/%d] %s → erro: %s",
                        i, len(codigos_ibge7), geocode, e)

    if not todos:
        log.warning("Nenhum dado do InfoDengue foi obtido.")
        return pd.DataFrame()

    df_info = pd.concat(todos, ignore_index=True)

    COLS_INFO = [
        "data_iniSE", "SE", "casos", "casos_est",
        "casos_est_min", "casos_est_max",
        "casprov", "casprov_est", "casprov_est_min", "casprov_est_max",
        "casconf", "municipio_geocodigo", "municipio_nome", "pop",
        "p_inc100k", "nivel_inc", "Rt", "p_rt1", "nivel",
        "receptivo", "transmissao",
        "tempmax", "tempmed", "tempmin",
        "umidmax", "umidmed", "umidmin",
        "id",
    ]
    for c in COLS_INFO:
        if c not in df_info.columns:
            df_info[c] = np.nan
    df_info = df_info[COLS_INFO]

    df_info["data_iniSE"] = pd.to_datetime(
        df_info["data_iniSE"], unit="ms", errors="coerce"
    )

    log.info("InfoDengue consolidado: %d linhas", len(df_info))
    return df_info


# ══════════════════════════════════════════════════════════════════════════════
#  ETAPA 3 — DIMENSÕES
# ══════════════════════════════════════════════════════════════════════════════
def construir_dim_tempo(df_sinan, df_info):
    log.info("Construindo tbDimTempo ...")
    datas = set()

    for col in ("DT_NOTIFIC", "DT_SIN_PRI"):
        if col in df_sinan.columns:
            for d in df_sinan[col].dropna().unique():
                datas.add(pd.Timestamp(d).normalize())

    if "data_iniSE" in df_info.columns:
        for d in df_info["data_iniSE"].dropna().unique():
            datas.add(pd.Timestamp(d).normalize())

    datas_ordenadas = sorted(datas)

    linhas, mapa = [], {}
    for idx, data in enumerate(datas_ordenadas, start=1):
        iso = data.isocalendar()
        linhas.append((idx, data, data.day, data.month, data.year, iso.week))
        mapa[data] = idx

    colunas = ["id_tempo", "data_completa", "dia", "mes", "ano",
               "semana_epidemiologica"]
    sql = gerar_insert_multiplo("tbDimTempo", colunas, linhas)
    log.info("  → %d datas únicas", len(linhas))
    return sql, mapa


def construir_dim_localidade(df_info, mapa_ibge):
    """
    Constrói tbDimLocalidade priorizando dados do InfoDengue (que tem população
    e nome), com fallback para o IBGE (que sempre tem código + nome).
    """
    log.info("Construindo tbDimLocalidade ...")

    linhas, mapa = [], {}

    # Primeiro: tenta usar o InfoDengue (tem código, nome E população)
    if not df_info.empty:
        df_loc = (df_info[["municipio_geocodigo", "municipio_nome", "pop"]]
                  .dropna(subset=["municipio_geocodigo"])
                  .drop_duplicates(subset=["municipio_geocodigo"]))
        for _, row in df_loc.iterrows():
            geo = str(row["municipio_geocodigo"])
            linhas.append((geo, UF_ALVO, row["municipio_nome"], row["pop"]))
            mapa[geo] = geo

    # Fallback: usa o IBGE para municípios que o InfoDengue não cobriu
    for cod6, dados in mapa_ibge.items():
        geo = dados["cod7"]
        if geo not in mapa:
            linhas.append((geo, UF_ALVO, dados["nome"], None))
            mapa[geo] = geo

    colunas = ["cod_ibge", "uf", "nome_municipio", "populacao"]
    sql = gerar_insert_multiplo("tbDimLocalidade", colunas, linhas)
    log.info("  → %d municípios", len(linhas))
    return sql, mapa


def construir_dim_paciente(df_sinan):
    log.info("Construindo tbDimPaciente ...")
    if df_sinan.empty:
        return "-- (sem dados de paciente)\n"

    # Verificação defensiva: só processa se as colunas existirem.
    cols_paciente = [c for c in ["NU_IDADE_N", "CS_SEXO"]
                     if c in df_sinan.columns]
    if not cols_paciente:
        log.warning("  → Nenhuma coluna de paciente disponível, pulando.")
        return "-- (colunas de paciente ausentes)\n"

    pacientes = (df_sinan[cols_paciente]
                 .drop_duplicates()
                 .reset_index(drop=True))
    linhas = [tuple(row[c] for c in cols_paciente)
              for _, row in pacientes.iterrows()]
    colunas = ["idade", "sexo"][:len(cols_paciente)]
    sql = gerar_insert_multiplo("tbDimPaciente", colunas, linhas)
    log.info("  → %d combinações", len(linhas))
    return sql


def construir_dim_diagnostico(df_sinan):
    log.info("Construindo tbDimDiagnostico ...")
    if df_sinan.empty:
        return "-- (sem dados de diagnóstico)\n"

    cols = ["CLASSI_FIN", "CRITERIO", "EVOLUCAO", "HOSPITALIZ",
            "SOROTIPO", "RESUL_NS1", "RESUL_SORO"]
    cols_existentes = [c for c in cols if c in df_sinan.columns]
    diags = (df_sinan[cols_existentes]
             .drop_duplicates()
             .reset_index(drop=True))

    linhas = [tuple(row[c] for c in cols_existentes)
              for _, row in diags.iterrows()]
    colunas = ["classificacao_final", "criterio", "evolucao", "hospitalizacao",
               "sorotipo", "resul_ns1", "resul_soro"][:len(cols_existentes)]
    sql = gerar_insert_multiplo("tbDimDiagnostico", colunas, linhas)
    log.info("  → %d combinações diagnósticas", len(linhas))
    return sql


def construir_dim_alerta(df_info):
    log.info("Construindo tbDimAlerta ...")
    if df_info.empty:
        return "-- (sem dados de alerta)\n", {}

    cols = ["nivel", "nivel_inc", "receptivo", "transmissao"]
    alertas = df_info[cols].drop_duplicates().reset_index(drop=True)

    linhas, mapa = [], {}
    for idx, row in alertas.iterrows():
        id_alerta = idx + 1
        chave = (row["nivel"], row["nivel_inc"],
                 row["receptivo"], row["transmissao"])
        linhas.append((id_alerta, *chave))
        mapa[chave] = id_alerta

    colunas = ["id_alerta", "nivel", "nivel_inc", "receptivo", "transmissao"]
    sql = gerar_insert_multiplo("tbDimAlerta", colunas, linhas)
    log.info("  → %d combinações de alerta", len(linhas))
    return sql, mapa


# ══════════════════════════════════════════════════════════════════════════════
#  ETAPA 4 — TABELAS-FATO
# ══════════════════════════════════════════════════════════════════════════════
def construir_fato_casos(df_info, mapa_tempo, mapa_local, mapa_alerta):
    log.info("Construindo tbFatoCasos ...")
    if df_info.empty:
        return "-- (sem dados de casos)\n"

    linhas = []
    for _, row in df_info.iterrows():
        data_norm = (pd.Timestamp(row["data_iniSE"]).normalize()
                     if pd.notna(row["data_iniSE"]) else None)
        id_tempo = mapa_tempo.get(data_norm)

        cod_ibge = str(row["municipio_geocodigo"])
        cod_ibge = cod_ibge if cod_ibge in mapa_local else None

        chave_alerta = (row["nivel"], row["nivel_inc"],
                        row["receptivo"], row["transmissao"])
        id_alerta = mapa_alerta.get(chave_alerta)

        if id_tempo is None or cod_ibge is None:
            continue

        linhas.append((
            row["id"], id_tempo, cod_ibge, id_alerta,
            row["SE"], row["casos"], row["casos_est"],
            row["casos_est_min"], row["casos_est_max"],
            row["casprov"], row["casprov_est"],
            row["casprov_est_min"], row["casprov_est_max"],
            row["casconf"], row["p_inc100k"], row["Rt"], row["p_rt1"],
        ))

    colunas = ["id_origem", "id_tempo", "cod_ibge", "id_alerta",
               "se", "casos", "casos_est", "casos_est_min", "casos_est_max",
               "casprov", "casprov_est", "casprov_est_min", "casprov_est_max",
               "casconf", "p_inc100k", "Rt", "p_rt1"]
    sql = gerar_insert_multiplo("tbFatoCasos", colunas, linhas)
    log.info("  → %d registros de casos", len(linhas))
    return sql


def construir_fato_clima(df_info, mapa_tempo, mapa_local):
    log.info("Construindo tbFatoClima ...")
    if df_info.empty:
        return "-- (sem dados de clima)\n"

    linhas = []
    for _, row in df_info.iterrows():
        data_norm = (pd.Timestamp(row["data_iniSE"]).normalize()
                     if pd.notna(row["data_iniSE"]) else None)
        id_tempo = mapa_tempo.get(data_norm)
        cod_ibge = str(row["municipio_geocodigo"])
        cod_ibge = cod_ibge if cod_ibge in mapa_local else None

        if id_tempo is None or cod_ibge is None:
            continue

        clima_cols = ["tempmax", "tempmed", "tempmin",
                      "umidmax", "umidmed", "umidmin"]
        if all(pd.isna(row[c]) for c in clima_cols):
            continue

        linhas.append((
            id_tempo, cod_ibge,
            row["tempmax"], row["tempmed"], row["tempmin"],
            row["umidmax"], row["umidmed"], row["umidmin"],
        ))

    colunas = ["id_tempo", "cod_ibge",
               "tempmax", "tempmed", "tempmin",
               "umidmax", "umidmed", "umidmin"]
    sql = gerar_insert_multiplo("tbFatoClima", colunas, linhas)
    log.info("  → %d registros de clima", len(linhas))
    return sql


# ══════════════════════════════════════════════════════════════════════════════
#  ETAPA 5 — ORQUESTRAÇÃO E GRAVAÇÃO DO .SQL
# ══════════════════════════════════════════════════════════════════════════════
def main():
    log.info("=" * 70)
    log.info("RADAR DA DENGUE — INÍCIO DO PIPELINE ETL")
    log.info("=" * 70)

    # 1) Extração
    df_sinan = extrair_datasus(UF_ALVO, ANOS_COLETA)
    mapa_ibge = buscar_municipios_ibge(UF_ALVO)
    municipios = listar_municipios_pa(df_sinan, mapa_ibge)
    df_info = extrair_infodengue(municipios)

    sql_tempo,  mapa_tempo  = construir_dim_tempo(df_sinan, df_info)
    sql_local,  mapa_local  = construir_dim_localidade(df_info, mapa_ibge)
    sql_paciente            = construir_dim_paciente(df_sinan)
    sql_diag                = construir_dim_diagnostico(df_sinan)
    sql_alerta, mapa_alerta = construir_dim_alerta(df_info)

    sql_fato_casos = construir_fato_casos(df_info, mapa_tempo,
                                          mapa_local, mapa_alerta)
    sql_fato_clima = construir_fato_clima(df_info, mapa_tempo, mapa_local)

    cabecalho = f"""-- =============================================================
--  Arquivo gerado automaticamente pelo etl_radar_dengue.py
--  Projeto: Radar da Dengue - Pará
--  Data de geração: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
--  Ordem de carga: Dimensões → Fatos (respeita FKs)
-- =============================================================

SET FOREIGN_KEY_CHECKS = 0;
SET NAMES utf8mb4;

"""
    rodape = """
SET FOREIGN_KEY_CHECKS = 1;
-- Fim da carga.
"""

    conteudo = "\n".join([
        cabecalho,
        "-- ===== DIMENSÕES =====", "",
        "-- tbDimTempo", sql_tempo,
        "-- tbDimLocalidade", sql_local,
        "-- tbDimPaciente", sql_paciente,
        "-- tbDimDiagnostico", sql_diag,
        "-- tbDimAlerta", sql_alerta,
        "-- ===== FATOS =====", "",
        "-- tbFatoCasos", sql_fato_casos,
        "-- tbFatoClima", sql_fato_clima,
        rodape,
    ])

    caminho_saida = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                 ARQUIVO_SQL_SAIDA)
    with open(caminho_saida, "w", encoding="utf-8") as f:
        f.write(conteudo)

    log.info("=" * 70)
    log.info("Arquivo gerado: %s", caminho_saida)
    log.info("Tamanho: %.2f KB", os.path.getsize(caminho_saida) / 1024)
    log.info("RADAR DA DENGUE — PIPELINE FINALIZADO COM SUCESSO")
    log.info("=" * 70)


if __name__ == "__main__":
    main()
