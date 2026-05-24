-- ==========================================================================================
-- PROJETO DE PORTFÓLIO: TELECOM ANALYTICS (OPERAÇÕES, CHURN E ESTOQUE)
-- ARQUIVO 05: POPULATE POSTGRESQL DATABASE
-- AUTOR: Especialista em Power BI & Data Engineering
-- OBJETIVO: Inserir dados sintéticos simulados no banco de dados PostgreSQL
--           para validar as consultas de extração analítica.
-- ==========================================================================================

-- Limpar dados existentes para evitar erros de chave primária ao re-executar
TRUNCATE TABLE tb_consumo_materiais CASCADE;
TRUNCATE TABLE tb_visitas_tecnicas CASCADE;
TRUNCATE TABLE tb_estoque_materiais CASCADE;
TRUNCATE TABLE tb_tecnicos CASCADE;
TRUNCATE TABLE tb_clientes CASCADE;

-- ------------------------------------------------------------------------------------------
-- 1. POPULANDO TB_CLIENTES
-- ------------------------------------------------------------------------------------------
INSERT INTO tb_clientes (id_cliente, nome_cliente, tipo_plano, velocidade_mb, valor_mensalidade, regiao_uf, cidade, status_contrato, data_adesao, data_cancelamento, data_nascimento, nps_historico, data_ultima_atualizacao) VALUES
('CLI001', 'Ana Silva', 'Fibra 500MB', 500, 149.90, 'SP', 'São Paulo', 'Ativo', '2024-01-15', NULL, '1990-05-20', 9, '2026-05-24 10:00:00'),
('CLI002', 'Bruno Souza', 'Coaxial 200MB', 200, 99.90, 'RJ', 'Rio de Janeiro', 'Cancelado', '2024-03-10', '2025-11-15', '1985-08-12', 4, '2025-11-15 15:30:00'),
('CLI003', 'Carlos Oliveira', 'Fibra 500MB', 500, 149.90, 'MG', 'Belo Horizonte', 'Ativo', '2024-06-01', NULL, '1978-11-30', 8, '2026-05-24 10:00:00'),
('CLI004', 'Daniela Lima', 'ADSL 50MB', 50, 69.90, 'PR', 'Curitiba', 'Ativo', '2025-01-20', NULL, '1995-02-14', 10, '2026-05-24 10:00:00'),
('CLI005', 'Eduardo Costa', 'Fibra 1GB', 1000, 199.90, 'SP', 'Campinas', 'Cancelado', '2023-05-10', '2024-08-12', '1982-04-25', 2, '2024-08-12 18:00:00'),
('CLI006', 'Fernanda Rocha', 'Fibra 200MB', 200, 109.90, 'SC', 'Florianópolis', 'Ativo', '2025-05-01', NULL, NULL, NULL, '2026-05-24 10:00:00');

-- ------------------------------------------------------------------------------------------
-- 2. POPULANDO TB_TECNICOS
-- ------------------------------------------------------------------------------------------
INSERT INTO tb_tecnicos (id_tecnico, nome_tecnico, regiao_atendimento, senioridade, status_atividade) VALUES
('TEC01', 'João Silva', 'SP', 'Pleno', 'Ativo'),
('TEC02', 'Maria Santos', 'RJ', 'Sênior', 'Ativo'),
('TEC03', 'Pedro Souza', 'PR', 'Júnior', 'Ativo'),
('TEC04', 'Lucas Oliveira', 'MG', 'Pleno', 'Ativo');

-- ------------------------------------------------------------------------------------------
-- 3. POPULANDO TB_VISITAS_TECNICAS
-- ------------------------------------------------------------------------------------------
INSERT INTO tb_visitas_tecnicas (id_visita, id_cliente, id_tecnico, tipo_servico, status_visita, data_agendamento, data_inicio_atendimento, data_fim_atendimento, tempo_deslocamento_minutos, sla_limite_horas, motivo_cancelamento, data_ultima_atualizacao) VALUES
('VIS001', 'CLI001', 'TEC01', 'Instalação', 'Concluída', '2024-01-16 08:00:00', '2024-01-16 08:45:00', '2024-01-16 10:15:00', 30, 4, NULL, '2024-01-16 10:30:00'),
('VIS002', 'CLI002', 'TEC02', 'Reparo (Sem Sinal)', 'Concluída', '2025-02-10 14:00:00', '2025-02-10 15:20:00', '2025-02-10 19:30:00', 45, 4, NULL, '2025-02-10 20:00:00'),
('VIS003', 'CLI003', 'TEC04', 'Reparo (Lentidão)', 'Concluída', '2025-05-12 09:00:00', '2025-05-12 09:30:00', '2025-05-12 11:00:00', 15, 24, NULL, '2025-05-12 11:30:00'),
('VIS004', 'CLI004', 'TEC03', 'Instalação', 'Concluída', '2025-01-22 10:00:00', '2025-01-22 10:15:00', '2025-01-22 12:00:00', 10, 8, NULL, '2025-01-22 12:15:00'),
('VIS005', 'CLI005', 'TEC02', 'Reparo (Sem Sinal)', 'Cancelada', '2024-05-20 13:00:00', NULL, NULL, NULL, 4, 'Cliente ausente', '2024-05-20 14:00:00');

-- ------------------------------------------------------------------------------------------
-- 4. POPULANDO TB_ESTOQUE_MATERIAIS
-- ------------------------------------------------------------------------------------------
INSERT INTO tb_estoque_materiais (id_material, nome_material, categoria, quantidade_disponivel, estoque_minimo_seguranca, custo_unitario, data_ultimo_inventario) VALUES
('MAT001', 'Modem ONT Wi-Fi 6', 'Equipamentos', 15, 20, 180.00, '2026-05-20 08:00:00'),
('MAT002', 'Cabo Drop Fibra (Metros)', 'Cabos', 1500, 500, 0.45, '2026-05-20 08:00:00'),
('MAT003', 'Conector Optico APC', 'Conectores', 120, 200, 1.20, '2026-05-20 08:00:00'),
('MAT004', 'Splitter Optico 1x8', 'Equipamentos', 45, 15, 35.50, '2026-05-20 08:00:00');

-- ------------------------------------------------------------------------------------------
-- 5. POPULANDO TB_CONSUMO_MATERIAIS
-- ------------------------------------------------------------------------------------------
INSERT INTO tb_consumo_materiais (id_consumo, id_visita, id_material, quantidade_consumida, data_consumo) VALUES
('CON001', 'VIS001', 'MAT001', 1, '2024-01-16 09:30:00'),
('CON002', 'VIS001', 'MAT002', 80, '2024-01-16 09:30:00'),
('CON003', 'VIS001', 'MAT003', 2, '2024-01-16 09:30:00'),
('CON004', 'VIS002', 'MAT002', 120, '2025-02-10 17:00:00'),
('CON005', 'VIS003', 'MAT002', 30, '2025-05-12 10:15:00');
