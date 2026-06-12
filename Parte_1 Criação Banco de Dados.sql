-- ============================================================================
--  PROJETO: Radar da Dengue - Pará
--  ARQUIVO: ddl_radar_dengue.sql
--
--  Esquema Estrela com:
--    - 5 Tabelas de Dimensão (contexto descritivo)
--    - 2 Tabelas de Fato (métricas numéricas)
-- ============================================================================
-- comentários

CREATE DATABASE radar_dengue_pa
    DEFAULT CHARACTER SET utf8mb4; -- suporte a acentos (importante: "São Félix do Xingu", etc)

USE radar_dengue_pa;


-- ============================================================================
--  PASSO A — DIMENSÕES (criadas PRIMEIRO porque os fatos vão referenciá-las)
-- ============================================================================


-- ─── 1. tbDimTempo ──────────────────────────────────────────────────────────
-- Armazena datas e semanas epidemiológicas.
CREATE TABLE tbDimTempo (
    id_tempo               INT AUTO_INCREMENT PRIMARY KEY,
    data_completa          DATE      NOT NULL UNIQUE,
    dia                    INT       NOT NULL,
    mes                    INT       NOT NULL,
    ano                    INT       NOT NULL,
    semana_epidemiologica  INT       NOT NULL
);


-- ─── 2. tbDimLocalidade ─────────────────────────────────────────────────────
-- Municípios do Pará. Usa o código IBGE como PK natural (não precisa inventar).
CREATE TABLE tbDimLocalidade (
    cod_ibge        CHAR(7)       PRIMARY KEY,
    uf              CHAR(2)       NOT NULL,
    nome_municipio  VARCHAR(100),
    populacao       INT
);


-- ─── 3. tbDimPaciente ───────────────────────────────────────────────────────
-- Combinações únicas de (idade, sexo) extraídas do DATASUS.
CREATE TABLE tbDimPaciente (
    id_paciente  INT AUTO_INCREMENT PRIMARY KEY,
    idade        INT,
    sexo         CHAR(1)         -- 'M', 'F' ou 'I'
);


-- ─── 4. tbDimDiagnostico ────────────────────────────────────────────────────
-- Combinações de exames e classificação. Códigos do SINAN.
CREATE TABLE tbDimDiagnostico (
    id_diagnostico       INT AUTO_INCREMENT PRIMARY KEY,
    classificacao_final  VARCHAR(2),
    criterio             VARCHAR(2),
    evolucao             VARCHAR(2),
    hospitalizacao       VARCHAR(2),
    sorotipo             VARCHAR(2),
    resul_ns1            VARCHAR(2),
    resul_soro           VARCHAR(2)
);


-- ─── 5. tbDimAlerta ─────────────────────────────────────────────────────────
-- Níveis de alerta do InfoDengue (1=Verde, 2=Amarelo, 3=Laranja, 4=Vermelho).
CREATE TABLE tbDimAlerta (
    id_alerta    INT AUTO_INCREMENT PRIMARY KEY,
    nivel        INT,
    nivel_inc    INT,
    receptivo    INT,
    transmissao  INT
);


-- ============================================================================
--  PASSO B — FATOS (criados DEPOIS porque referenciam as dimensões)
-- ============================================================================


-- ─── 6. tbFatoCasos ─────────────────────────────────────────────────────────
-- Métricas semanais de casos por município (InfoDengue).
CREATE TABLE tbFatoCasos (
    id_caso          INT AUTO_INCREMENT PRIMARY KEY,
    id_origem        BIGINT,

    -- Chaves estrangeiras (FKs)
    id_tempo         INT       NOT NULL,
    cod_ibge         CHAR(7)   NOT NULL,
    id_alerta        INT,

    -- Métricas
    se               INT,
    casos            INT,
    casos_est        DECIMAL(10,2),
    casos_est_min    DECIMAL(10,2),
    casos_est_max    DECIMAL(10,2),
    casprov          INT,
    casprov_est      DECIMAL(10,2),
    casprov_est_min  DECIMAL(10,2),
    casprov_est_max  DECIMAL(10,2),
    casconf          INT,
    p_inc100k        DECIMAL(10,4),
    Rt               DECIMAL(10,4),
    p_rt1            DECIMAL(6,4),

    FOREIGN KEY (id_tempo)  REFERENCES tbDimTempo(id_tempo),
    FOREIGN KEY (cod_ibge)  REFERENCES tbDimLocalidade(cod_ibge),
    FOREIGN KEY (id_alerta) REFERENCES tbDimAlerta(id_alerta)
);


-- ─── 7. tbFatoClima ─────────────────────────────────────────────────────────
-- Métricas climáticas semanais por município (InfoDengue).
CREATE TABLE tbFatoClima (
    id_clima   INT AUTO_INCREMENT PRIMARY KEY,

    -- Chaves estrangeiras (FKs)
    id_tempo   INT       NOT NULL,
    cod_ibge   CHAR(7)   NOT NULL,

    -- Métricas
    tempmax    DECIMAL(5,2),
    tempmed    DECIMAL(5,2),
    tempmin    DECIMAL(5,2),
    umidmax    DECIMAL(5,2),
    umidmed    DECIMAL(5,2),
    umidmin    DECIMAL(5,2),

    FOREIGN KEY (id_tempo) REFERENCES tbDimTempo(id_tempo),
    FOREIGN KEY (cod_ibge) REFERENCES tbDimLocalidade(cod_ibge)
);
