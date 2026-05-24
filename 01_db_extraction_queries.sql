-- ==========================================================================================
-- PROJETO DE PORTFÓLIO: TELECOM ANALYTICS (OPERAÇÕES, CHURN E ESTOQUE)
-- ARQUIVO 01: SQL EXTRACTION AND DATABASE SETUP
-- AUTOR: Especialista em Power BI & Data Engineering
-- OBJETIVO: Simular o banco de dados transacional de origem e criar queries de extração
--           analítica para a camada de ingestão do Databricks/Data Lake.
-- ==========================================================================================

/*
  CONTEXTO DE NEGÓCIO:
  Este script cria o esquema lógico das tabelas operacionais da operadora de telecomunicações
  e define as consultas SQL utilizadas para alimentar o pipeline de dados.
  As consultas utilizam boas práticas como CTEs (Common Table Expressions), Window Functions,
  conversão de tipos e filtros de extração incremental.
*/

-- ------------------------------------------------------------------------------------------
-- SEÇÃO 1: ESTRUTURA DO BANCO DE DADOS OPERACIONAL (DDL)
-- ------------------------------------------------------------------------------------------

-- Tabela de Clientes e Contratos
CREATE TABLE tb_clientes (
    id_cliente VARCHAR(50) PRIMARY KEY,
    nome_cliente VARCHAR(100) NOT NULL,
    tipo_plano VARCHAR(30) NOT NULL, -- Ex: 'Fibra 500MB', 'Coaxial 200MB', 'ADSL 50MB'
    velocidade_mb INT NOT NULL,
    valor_mensalidade NUMERIC(10, 2) NOT NULL,
    regiao_uf CHAR(2) NOT NULL,
    cidade VARCHAR(100) NOT NULL,
    status_contrato VARCHAR(20) NOT NULL, -- Ex: 'Ativo', 'Cancelado', 'Suspenso'
    data_adesao DATE NOT NULL,
    data_cancelamento DATE,
    data_nascimento DATE,
    nps_historico INT, -- Nota de satisfação de 0 a 10
    data_ultima_atualizacao TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabela de Técnicos de Campo
CREATE TABLE tb_tecnicos (
    id_tecnico VARCHAR(50) PRIMARY KEY,
    nome_tecnico VARCHAR(100) NOT NULL,
    regiao_atendimento CHAR(2) NOT NULL,
    senioridade VARCHAR(20) NOT NULL, -- Ex: 'Junior', 'Pleno', 'Senior'
    status_atividade VARCHAR(20) NOT NULL -- Ex: 'Ativo', 'Afastado', 'Desligado'
);

-- Tabela de Ordens de Serviço / Visitas Técnicas
CREATE TABLE tb_visitas_tecnicas (
    id_visita VARCHAR(50) PRIMARY KEY,
    id_cliente VARCHAR(50) REFERENCES tb_clientes(id_cliente),
    id_tecnico VARCHAR(50) REFERENCES tb_tecnicos(id_tecnico),
    tipo_servico VARCHAR(50) NOT NULL, -- Ex: 'Instalação', 'Reparo (Sem Sinal)', 'Reparo (Lentidão)', 'Retirada'
    status_visita VARCHAR(30) NOT NULL, -- Ex: 'Concluída', 'Cancelada', 'Reagendada'
    data_agendamento TIMESTAMP NOT NULL,
    data_inicio_atendimento TIMESTAMP,
    data_fim_atendimento TIMESTAMP,
    tempo_deslocamento_minutos INT,
    sla_limite_horas INT NOT NULL, -- SLA de atendimento conforme contrato
    motivo_cancelamento VARCHAR(255),
    data_ultima_atualizacao TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabela de Cadastro de Materiais (Estoque)
CREATE TABLE tb_estoque_materiais (
    id_material VARCHAR(50) PRIMARY KEY,
    nome_material VARCHAR(100) NOT NULL, -- Ex: 'Modem ONT Wi-Fi 6', 'Cabo Drop Fibra (Metros)', 'Conector Optico APC'
    categoria VARCHAR(50) NOT NULL, -- Ex: 'Equipamentos', 'Cabos', 'Conectores'
    quantidade_disponivel INT NOT NULL,
    estoque_minimo_seguranca INT NOT NULL, -- Ponto de ressuprimento
    custo_unitario NUMERIC(10, 2) NOT NULL,
    data_ultimo_inventario TIMESTAMP
);

-- Tabela de Consumo de Materiais por Visita Técnica
CREATE TABLE tb_consumo_materiais (
    id_consumo VARCHAR(50) PRIMARY KEY,
    id_visita VARCHAR(50) REFERENCES tb_visitas_tecnicas(id_visita),
    id_material VARCHAR(50) REFERENCES tb_estoque_materiais(id_material),
    quantidade_consumida INT NOT NULL,
    data_consumo TIMESTAMP NOT NULL
);


-- ------------------------------------------------------------------------------------------
-- SEÇÃO 2: QUERIES DE EXTRAÇÃO ANALÍTICA (ELT/ETL)
-- ------------------------------------------------------------------------------------------

-- QUERY 1: Extração Consolidada de Clientes com Cálculo de Churn e Cohort (Incremental)
-- Esta query extrai o estado atual do cliente e calcula métricas prévias de ciclo de vida.
WITH cte_cliente_metrics AS (
    SELECT 
        id_cliente,
        nome_cliente,
        tipo_plano,
        velocidade_mb,
        valor_mensalidade,
        regiao_uf,
        cidade,
        status_contrato,
        data_adesao,
        data_cancelamento,
        -- Cálculo da idade do cliente em anos com base na adesão
        EXTRACT(YEAR FROM AGE(CURRENT_DATE, data_nascimento)) AS idade_cliente,
        -- Tempo de contrato em meses
        CASE 
            WHEN status_contrato = 'Cancelado' THEN 
                (EXTRACT(YEAR FROM AGE(data_cancelamento, data_adesao)) * 12) + EXTRACT(MONTH FROM AGE(data_cancelamento, data_adesao))
            ELSE 
                (EXTRACT(YEAR FROM AGE(CURRENT_DATE, data_adesao)) * 12) + EXTRACT(MONTH FROM AGE(CURRENT_DATE, data_adesao))
        END AS tempo_contrato_meses,
        nps_historico,
        data_ultima_atualizacao
    FROM tb_clientes
)
SELECT 
    *,
    -- Classificação do cliente por faixa de valor de mensalidade
    CASE 
        WHEN valor_mensalidade >= 150.00 THEN 'Premium'
        WHEN valor_mensalidade >= 90.00 THEN 'Standard'
        ELSE 'Básico'
    END AS categoria_receita,
    -- Identificação de Cohort (Ano/Mês de entrada)
    TO_CHAR(data_adesao, 'YYYY-MM') AS cohort_adesao
FROM cte_cliente_metrics
-- Filtro incremental para carga delta no Data Lake (Exemplo de parâmetro dinâmico)
WHERE data_ultima_atualizacao >= :data_corte;


-- QUERY 2: Extração de Ordens de Serviço e Visitas Técnicas com Lógica de SLA
-- Essa query calcula durações operacionais e classifica se a visita cumpriu o SLA acordado.
WITH cte_visitas_calculadas AS (
    SELECT 
        v.id_visita,
        v.id_cliente,
        v.id_tecnico,
        v.tipo_servico,
        v.status_visita,
        v.data_agendamento,
        v.data_inicio_atendimento,
        v.data_fim_atendimento,
        v.tempo_deslocamento_minutos,
        v.sla_limite_horas,
        -- Diferença em horas entre o agendamento e o fim do atendimento (tempo total de resolução)
        (EXTRACT(EPOCH FROM (v.data_fim_atendimento - v.data_agendamento)) / 3600) AS tempo_resolucao_horas,
        -- Tempo real que o técnico passou realizando o serviço (em minutos)
        (EXTRACT(EPOCH FROM (v.data_fim_atendimento - v.data_inicio_atendimento)) / 60) AS tempo_execucao_minutos,
        v.motivo_cancelamento,
        v.data_ultima_atualizacao
    FROM tb_visitas_tecnicas v
)
SELECT 
    vc.*,
    -- Lógica de Negócio: Verificação de SLA (Estouro de prazo)
    CASE 
        WHEN vc.status_visita = 'Cancelada' THEN 'N/A'
        WHEN vc.tempo_resolucao_horas <= vc.sla_limite_horas THEN 'Dentro do SLA'
        ELSE 'Fora do SLA'
    END AS status_sla,
    -- Indicador numérico binário para facilidade de cálculo de taxa de SLA no Power BI
    CASE 
        WHEN vc.status_visita = 'Concluída' AND vc.tempo_resolucao_horas <= vc.sla_limite_horas THEN 1
        WHEN vc.status_visita = 'Concluída' AND vc.tempo_resolucao_horas > vc.sla_limite_horas THEN 0
        ELSE NULL 
    END AS is_sla_complied
FROM cte_visitas_calculadas vc
WHERE vc.data_ultima_atualizacao >= :data_corte;


-- QUERY 3: Extração de Estoque e Alertas de Ponto de Ressuprimento (Safety Stock)
-- Esta consulta cruza a posição de estoque físico com regras de reabastecimento crítico.
SELECT 
    e.id_material,
    e.nome_material,
    e.categoria,
    e.quantidade_disponivel,
    e.estoque_minimo_seguranca,
    e.custo_unitario,
    e.quantidade_disponivel * e.custo_unitario AS valor_estoque_total,
    -- Regra de Alerta de Estoque
    CASE 
        WHEN e.quantidade_disponivel = 0 THEN 'Sem Estoque'
        WHEN e.quantidade_disponivel < e.estoque_minimo_seguranca THEN 'Abaixo do Mínimo (Ressuprimento)'
        WHEN e.quantidade_disponivel <= (e.estoque_minimo_seguranca * 1.5) THEN 'Atenção (Estoque Baixo)'
        ELSE 'Estoque Saudável'
    END AS status_seguranca_estoque
FROM tb_estoque_materiais e;


-- QUERY 4: Consumo Consolidado de Materiais por Visita e Técnico (Análise de Desperdício)
-- Query analítica rica com Window Functions para classificar materiais mais consumidos por região.
WITH cte_consumo_detalhado AS (
    SELECT 
        c.id_consumo,
        c.id_visita,
        c.id_material,
        c.quantidade_consumida,
        c.data_consumo,
        v.id_tecnico,
        t.nome_tecnico,
        t.regiao_atendimento,
        e.nome_material,
        e.custo_unitario,
        (c.quantidade_consumida * e.custo_unitario) AS custo_total_consumido
    FROM tb_consumo_materiais c
    INNER JOIN tb_visitas_tecnicas v ON c.id_visita = v.id_visita
    INNER JOIN tb_tecnicos t ON v.id_tecnico = t.id_tecnico
    INNER JOIN tb_estoque_materiais e ON c.id_material = e.id_material
)
SELECT 
    *,
    -- Classificação (Rank) dos materiais mais caros consumidos por região de atendimento
    DENSE_RANK() OVER (
        PARTITION BY regiao_atendimento 
        ORDER BY custo_total_consumido DESC
    ) AS rank_custo_material_regiao
FROM cte_consumo_detalhado;
