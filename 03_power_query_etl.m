// ==========================================================================================
// PROJETO DE PORTFÓLIO: TELECOM ANALYTICS (OPERAÇÕES, CHURN E ESTOQUE)
// ARQUIVO 03: POWER QUERY M SCRIPTS
// AUTOR: Especialista em Power BI & Data Engineering
// OBJETIVO: Definir a lógica de conexão parametrizada, limpeza final e carregamento das
//           tabelas Gold do Databricks/Delta Lake no Power BI Desktop.
// ==========================================================================================

/*
  INSTRUÇÃO DE USO:
  No Power BI Desktop, abra o Power Query, vá em "Editor Avançado" (Advanced Editor) para cada
  tabela e cole o código correspondente. Os parâmetros "pServerHost" e "pHTTPPath" devem ser
  criados previamente como parâmetros do Power Query.
*/

// ------------------------------------------------------------------------------------------
// SEÇÃO 1: PARÂMETROS GLOBAIS DE CONEXÃO (BOAS PRÁTICAS DE ALM/CI-CD)
// ------------------------------------------------------------------------------------------

/*
  Instruções para criação no Power Query:
  
  [pServerHost]
  Tipo: Texto
  Valor Sugerido: "adb-xxxxxxxxx.azuredatabricks.net"
  
  [pHTTPPath]
  Tipo: Texto
  Valor Sugerido: "/sql/1.0/endpoints/xxxxxxxxxxxx"
*/


// ------------------------------------------------------------------------------------------
// SEÇÃO 2: TABELA - DimClientes
// ------------------------------------------------------------------------------------------
/*
  Nome da Consulta no Power Query: DimClientes
  Carrega os dados demográficos e status contratuais dos clientes da camada Gold.
*/
let
    // Conexão dinâmica ao Databricks utilizando os parâmetros declarados
    Source = Databricks.Catalogs(pServerHost, pHTTPPath, [Catalog=null, Database=null]),
    
    // Navegação até a tabela física no catálogo do Unity Catalog ou Hive Metastore
    HiveMetastore = Source{[Name="hive_metastore",Kind="Database"]}[Data],
    GoldSchema = HiveMetastore{[Name="telecom_gold",Kind="Schema"]}[Data],
    DimClientesTable = GoldSchema{[Name="dim_clientes",Kind="Table"]}[Data],
    
    // Etapa de transformação e tipagem explícita para garantir performance do Vertipaq
    TransformarTipos = Table.TransformColumnTypes(DimClientesTable,{
        {"sk_cliente", type text},
        {"nome_cliente", type text},
        {"tipo_plano", type text},
        {"velocidade_mb", Int64.Type},
        {"valor_mensalidade", Currency.Type},
        {"regiao_uf", type text},
        {"cidade", type text},
        {"status_contrato", type text},
        {"data_adesao", type date},
        {"data_cancelamento", type date},
        {"idade_anos", type number},
        {"tempo_permanencia_meses", type number},
        {"is_churn", Int64.Type},
        {"nps_historico", Int64.Type}
    }),
    
    // Substituição de valor nulo no NPS (-1) por algo amigável ou tratamento lógico
    SubstituirNPSNulo = Table.ReplaceValue(TransformarTipos, -1, null, Replacer.ReplaceValue, {"nps_historico"}),
    
    // Filtro de Segurança / LGPD (Exemplo: Se necessário remover o nome do cliente em ambientes de teste)
    RemoverDuplicadosDummy = Table.Distinct(SubstituirNPSNulo, {"sk_cliente"})
in
    RemoverDuplicadosDummy;


// ------------------------------------------------------------------------------------------
// SEÇÃO 3: TABELA - DimMateriais
// ------------------------------------------------------------------------------------------
/*
  Nome da Consulta no Power Query: DimMateriais
  Carrega informações de estoque mínimo, custo unitário e valor total em estoque.
*/
let
    Source = Databricks.Catalogs(pServerHost, pHTTPPath, [Catalog=null, Database=null]),
    HiveMetastore = Source{[Name="hive_metastore",Kind="Database"]}[Data],
    GoldSchema = HiveMetastore{[Name="telecom_gold",Kind="Schema"]}[Data],
    DimMateriaisTable = GoldSchema{[Name="dim_materiais",Kind="Table"]}[Data],
    
    TransformarTipos = Table.TransformColumnTypes(DimMateriaisTable,{
        {"sk_material", type text},
        {"nome_material", type text},
        {"categoria", type text},
        {"quantidade_disponivel", Int64.Type},
        {"estoque_minimo_seguranca", Int64.Type},
        {"custo_unitario", Currency.Type},
        {"valor_total_inventario", Currency.Type},
        {"status_estoque", type text}
    })
in
    TransformarTipos;


// ------------------------------------------------------------------------------------------
// SEÇÃO 4: TABELA - FactVisitas
// ------------------------------------------------------------------------------------------
/*
  Nome da Consulta no Power Query: FactVisitas
  Tabela de Fatos de Visitas Técnicas contendo tempos de atendimento e cumprimento de SLA.
*/
let
    Source = Databricks.Catalogs(pServerHost, pHTTPPath, [Catalog=null, Database=null]),
    HiveMetastore = Source{[Name="hive_metastore",Kind="Database"]}[Data],
    GoldSchema = HiveMetastore{[Name="telecom_gold",Kind="Schema"]}[Data],
    FactVisitasTable = GoldSchema{[Name="fat_visitas",Kind="Table"]}[Data],
    
    TransformarTipos = Table.TransformColumnTypes(FactVisitasTable,{
        {"sk_visita", type text},
        {"fk_cliente", type text},
        {"id_tecnico", type text},
        {"tipo_servico", type text},
        {"status_visita", type text},
        {"data_agendamento", type datetime},
        {"data_inicio_atendimento", type datetime},
        {"data_fim_atendimento", type datetime},
        {"tempo_deslocamento_minutos", Int64.Type},
        {"tempo_atendimento_minutos", type number},
        {"tempo_resolucao_horas", type number},
        {"sla_limite_horas", Int64.Type},
        {"is_sla_compliance", Int64.Type},
        {"motivo_cancelamento", type text}
    }),
    
    // Adiciona uma coluna de data (Date Only) para relacionamento fácil com a tabela dCalendario
    AdicionarDataChave = Table.AddColumn(TransformarTipos, "data_referencia_key", each DateTime.Date([data_agendamento]), type date)
in
    AdicionarDataChave;


// ------------------------------------------------------------------------------------------
// SEÇÃO 5: TABELA - FactConsumo
// ------------------------------------------------------------------------------------------
/*
  Nome da Consulta no Power Query: FactConsumo
  Tabela de Fato que registra a quantidade e o custo dos materiais aplicados em cada visita.
*/
let
    Source = Databricks.Catalogs(pServerHost, pHTTPPath, [Catalog=null, Database=null]),
    HiveMetastore = Source{[Name="hive_metastore",Kind="Database"]}[Data],
    GoldSchema = HiveMetastore{[Name="telecom_gold",Kind="Schema"]}[Data],
    FactConsumoTable = GoldSchema{[Name="fat_consumo",Kind="Table"]}[Data],
    
    TransformarTipos = Table.TransformColumnTypes(FactConsumoTable,{
        {"sk_consumo", type text},
        {"fk_visita", type text},
        {"fk_material", type text},
        {"quantidade_consumida", Int64.Type},
        {"data_consumo", type datetime},
        {"custo_total_consumo", Currency.Type}
    }),
    
    // Adiciona data_consumo_key para relacionamento com a dimensão dCalendario
    AdicionarDataConsumoKey = Table.AddColumn(TransformarTipos, "data_consumo_key", each DateTime.Date([data_consumo]), type date)
in
    AdicionarDataConsumoKey;
