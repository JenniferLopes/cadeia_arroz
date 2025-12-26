# PROJETO: Análise da Produção de Grãos no Brasil
#Ingestão via BigQuery, transformação em arquitetura Medallion e consumo analítico com R/dbplyr

# Funcionalidades principais:
#   1. Salva os resultados das camadas Bronze, Silver e Gold em
#      diretórios locais separados ("bronze/", "silver/" e "gold/").
#   2. Cria datasets separados no BigQuery para cada camada (Bronze, Silver e
#      Gold) e exporta as tabelas para esses datasets. Dessa forma, as
#      consultas no BigQuery ficam mais organizadas e segmentadas por camada.

library(pacman)
pacman::p_load(
  basedosdados, data.table, dplyr, tidyr, ggplot2, scales,
  DBI, bigrquery, dbplyr)

# ---------------------------------------------------------------------------
# CONFIGURAÇÃO
# ---------------------------------------------------------------------------
# Billing da Base dos Dados
bd_billing_id <- Sys.getenv("BD_BILLING_ID", "pipeline-pam")
basedosdados::set_billing_id(bd_billing_id)

# Definir produtos a analisar
produtos_target <- c("Soja (em grão)", "Milho (em grão)", "Arroz (em casca)")

# Leitura de projeto e dataset base do BigQuery a partir de variáveis de ambiente
project_id  <- Sys.getenv("GCP_PROJECT_ID", "pipeline-pam")
base_dataset_id <- Sys.getenv("BQ_DATASET_ID", "analise_lavouras")

# Definir nomes de datasets por camada
dataset_bronze <- paste0(base_dataset_id, "_bronze")
dataset_silver <- paste0(base_dataset_id, "_silver")
dataset_gold   <- paste0(base_dataset_id, "_gold")

# Função auxiliar para criação de datasets no BigQuery
create_dataset_if_needed <- function(dataset_name) {
  ds <- bigrquery::bq_dataset(project_id, dataset_name)
  tryCatch({
    bigrquery::bq_dataset_create(ds)
  }, error = function(e) {
    # Se o dataset já existir, ignorar o erro
    if (!grepl("Already Exists", e$message)) stop(e)
  })
  return(ds)
}

# Criar datasets para Bronze, Silver e Gold
create_dataset_if_needed(dataset_bronze)
create_dataset_if_needed(dataset_silver)
create_dataset_if_needed(dataset_gold)

# Função de upload para BigQuery
upload_to_bq <- function(data, dataset_name, table_name) {
  # dataset_name é passado explicitamente (bronze, silver ou gold)
  bq_tbl <- bigrquery::bq_table(project_id, dataset_name, table_name)
  bigrquery::bq_table_upload(
    x = bq_tbl,
    values = data,
    create_disposition = "CREATE_IF_NEEDED",
    write_disposition  = "WRITE_TRUNCATE"
  )
}

# Função auxiliar para salvar data.table em formato CSV em um diretório
save_to_folder <- function(dt, folder, filename) {
  dir.create(folder, showWarnings = FALSE, recursive = TRUE)
  data.table::fwrite(dt, file = file.path(folder, filename))
}

# ---------------------------------------------------------------------------
# CAMADA BRONZE
# Extrai colunas necessárias, filtra produtos e gera métricas básicas.
# Salva resultado em diretório "bronze" e exporta para dataset Bronze.
# ---------------------------------------------------------------------------
query <- "
SELECT
  dados.ano as ano,
  dados.sigla_uf AS sigla_uf,
  diretorio_sigla_uf.nome AS sigla_uf_nome,
  dados.id_municipio AS id_municipio,
  diretorio_id_municipio.nome AS id_municipio_nome,
  dados.produto as produto,
  dados.area_plantada as area_plantada,
  dados.area_colhida as area_colhida,
  dados.quantidade_produzida as quantidade_produzida,
  dados.valor_producao as valor_producao
FROM `basedosdados.br_ibge_pam.lavoura_temporaria` AS dados
LEFT JOIN (
  SELECT DISTINCT sigla, nome
  FROM `basedosdados.br_bd_diretorios_brasil.uf`
) AS diretorio_sigla_uf
  ON dados.sigla_uf = diretorio_sigla_uf.sigla
LEFT JOIN (
  SELECT DISTINCT id_municipio, nome
  FROM `basedosdados.br_bd_diretorios_brasil.municipio`
) AS diretorio_id_municipio
  ON dados.id_municipio = diretorio_id_municipio.id_municipio
"

resultado <- basedosdados::read_sql(query, billing_project_id = basedosdados::get_billing_id())

# Filtragem e cálculos básicos para Bronze
df_bronze <- resultado |>
  filter(
    produto %in% produtos_target,
    !is.na(quantidade_produzida), quantidade_produzida > 0,
    !is.na(area_colhida), area_colhida > 0
  ) |>
  mutate(
    produtividade_t_ha  = quantidade_produzida / area_colhida,
    valor_por_tonelada  = valor_producao / quantidade_produzida,
    produto_grupo = case_when(
      produto == "Soja (em grão)"  ~ "Soja",
      produto == "Milho (em grão)" ~ "Milho",
      produto == "Arroz (em casca)" ~ "Arroz",
      TRUE ~ produto
    )
  ) |>
  select(
    ano, sigla_uf, sigla_uf_nome, id_municipio, id_municipio_nome,
    produto_grupo, area_plantada, area_colhida, quantidade_produzida,
    valor_producao, produtividade_t_ha, valor_por_tonelada
  ) |>
  as.data.table()

# Liberar memória
rm(resultado)
gc()

# Salvar Bronze em diretório e exportar para BigQuery
save_to_folder(df_bronze, "bronze", "bronze_lavouras_raw.csv")
upload_to_bq(df_bronze, dataset_bronze, "bronze_lavouras_raw")

# ---------------------------------------------------------------------------
# CAMADA SILVER: Processamento por cultura
# ---------------------------------------------------------------------------
processar_cultura <- function(df, cultura) {
  # Filtra a cultura
  df_cultura <- df[produto_grupo == cultura]
  # Quantis para a cultura
  q_prod_25  <- quantile(df_cultura$produtividade_t_ha, 0.25, na.rm = TRUE)
  q_prod_75  <- quantile(df_cultura$produtividade_t_ha, 0.75, na.rm = TRUE)
  q_prod_99  <- quantile(df_cultura$produtividade_t_ha, 0.99, na.rm = TRUE)
  q_valor_95 <- quantile(df_cultura$valor_por_tonelada, 0.95, na.rm = TRUE)
  # Converte para data.table
  data.table::setDT(df_cultura)
  # Transformações
  df_silver <- df_cultura[
    ,
    .(
      ano                  = as.integer(ano),
      id_municipio,
      id_municipio_nome,
      sigla_uf,
      sigla_uf_nome,
      produto_grupo,
      area_plantada,
      area_colhida,
      quantidade_produzida,
      valor_producao,
      produtividade_t_ha,
      valor_por_tonelada,
      intensidade_uso_terra = area_colhida / area_plantada,
      receita_por_hectare   = valor_producao / area_colhida,
      regiao = fcase(
        sigla_uf %chin% c("AC","AM","AP","PA","RO","RR","TO"), "Norte",
        sigla_uf %chin% c("AL","BA","CE","MA","PB","PE","PI","RN","SE"), "Nordeste",
        sigla_uf %chin% c("GO","MT","MS","DF"), "Centro-Oeste",
        sigla_uf %chin% c("ES","MG","RJ","SP"), "Sudeste",
        sigla_uf %chin% c("PR","RS","SC"), "Sul",
        default = "Outro"
      ),
      classe_produtividade = fcase(
        produtividade_t_ha < q_prod_25, "Baixa",
        produtividade_t_ha < q_prod_75, "Média",
        default = "Alta"
      ),
      flag_perda_plantio = (area_colhida / area_plantada) < 0.8,
      flag_alto_valor    = valor_por_tonelada > q_valor_95
    )
  ]
  # Remove outliers
  df_silver <- df_silver[
    produtividade_t_ha > 0 &
    produtividade_t_ha < q_prod_99 &
    valor_por_tonelada > 0
  ]
  return(df_silver)
}

# Processar cada cultura
silver_soja  <- processar_cultura(copy(df_bronze), "Soja")
silver_milho <- processar_cultura(copy(df_bronze), "Milho")
silver_arroz <- processar_cultura(copy(df_bronze), "Arroz")

# Combina Silver completo (para emergentes e cálculos mais complexos)
silver_completo <- rbindlist(list(silver_soja, silver_milho, silver_arroz), use.names = TRUE)

# Salvar Silver em diretório e exportar
save_to_folder(silver_soja,  "silver", "silver_lavouras_soja.csv")
save_to_folder(silver_milho, "silver", "silver_lavouras_milho.csv")
save_to_folder(silver_arroz, "silver", "silver_lavouras_arroz.csv")

# Exportar Silver para BigQuery datasets específicos
upload_to_bq(silver_soja,  dataset_silver, "silver_lavouras_soja")
upload_to_bq(silver_milho, dataset_silver, "silver_lavouras_milho")
upload_to_bq(silver_arroz, dataset_silver, "silver_lavouras_arroz")

# ---------------------------------------------------------------------------
# AGREGAÇÕES SILVER (município e UF)
# ---------------------------------------------------------------------------
agregar_municipio <- function(dt) {
  dt[, .(
    total_area_plantada = sum(area_plantada),
    total_area_colhida  = sum(area_colhida),
    total_producao      = sum(quantidade_produzida),
    total_valor         = sum(valor_producao),
    prod_media          = sum(quantidade_produzida) / sum(area_colhida)
  ), by = .(ano, id_municipio, id_municipio_nome, sigla_uf, regiao, produto_grupo)]
}

agregar_uf <- function(dt) {
  dt[, .(
    total_area_plantada   = sum(area_plantada),
    total_area_colhida    = sum(area_colhida),
    total_producao        = sum(quantidade_produzida),
    total_valor           = sum(valor_producao),
    prod_media            = sum(quantidade_produzida) / sum(area_colhida),
    municipios_produtores = uniqueN(id_municipio)
  ), by = .(ano, sigla_uf, sigla_uf_nome, regiao, produto_grupo)]
}

silver_municipio_soja  <- agregar_municipio(silver_soja)
silver_municipio_milho <- agregar_municipio(silver_milho)
silver_municipio_arroz <- agregar_municipio(silver_arroz)

silver_uf_soja  <- agregar_uf(silver_soja)
silver_uf_milho <- agregar_uf(silver_milho)
silver_uf_arroz <- agregar_uf(silver_arroz)

silver_municipio_ano <- rbindlist(list(silver_municipio_soja, silver_municipio_milho, silver_municipio_arroz), use.names = TRUE)
silver_uf_ano        <- rbindlist(list(silver_uf_soja, silver_uf_milho, silver_uf_arroz), use.names = TRUE)

# Salvar agregados Silver em diretório
save_to_folder(silver_municipio_soja,  "silver", "silver_municipio_soja.csv")
save_to_folder(silver_municipio_milho, "silver", "silver_municipio_milho.csv")
save_to_folder(silver_municipio_arroz, "silver", "silver_municipio_arroz.csv")
save_to_folder(silver_uf_soja,         "silver", "silver_uf_soja.csv")
save_to_folder(silver_uf_milho,        "silver", "silver_uf_milho.csv")
save_to_folder(silver_uf_arroz,        "silver", "silver_uf_arroz.csv")

# Exportar agregados Silver para BigQuery dataset Silver
upload_to_bq(silver_municipio_soja,  dataset_silver, "silver_municipio_soja")
upload_to_bq(silver_municipio_milho, dataset_silver, "silver_municipio_milho")
upload_to_bq(silver_municipio_arroz, dataset_silver, "silver_municipio_arroz")
upload_to_bq(silver_uf_soja,         dataset_silver, "silver_uf_soja")
upload_to_bq(silver_uf_milho,        dataset_silver, "silver_uf_milho")
upload_to_bq(silver_uf_arroz,        dataset_silver, "silver_uf_arroz")

# ---------------------------------------------------------------------------
# CAMADA GOLD: Métricas usando agregações
# ---------------------------------------------------------------------------
setDT(silver_uf_ano)
setDT(silver_municipio_ano)

# GOLD 1: Evolução temporal nacional
gold_evolucao_nacional <- silver_uf_ano[
  ,
  .(
    producao_total_ton    = sum(total_producao, na.rm = TRUE),
    area_total_ha         = sum(total_area_colhida, na.rm = TRUE),
    valor_total_mil_reais = sum(total_valor, na.rm = TRUE) / 1000,
    produtividade_media   = sum(total_producao, na.rm = TRUE) / sum(total_area_colhida, na.rm = TRUE),
    preco_medio_ton       = sum(total_valor, na.rm = TRUE) / sum(total_producao, na.rm = TRUE),
    municipios_produtores = sum(municipios_produtores, na.rm = TRUE)
  ),
  by = .(ano, produto_grupo)
]
setorder(gold_evolucao_nacional, produto_grupo, ano)
gold_evolucao_nacional[
  ,
  `:=`(
    var_producao_pct      = (producao_total_ton / shift(producao_total_ton) - 1) * 100,
    var_produtividade_pct = (produtividade_media / shift(produtividade_media) - 1) * 100,
    indice_producao       = producao_total_ton / first(producao_total_ton) * 100
  ),
  by = produto_grupo
]

# GOLD 2: Ranking de estados (último ano)
ano_max <- max(silver_uf_ano$ano, na.rm = TRUE)
gold_ranking_estados <- silver_uf_ano[
  ano == ano_max,
  .(
    total_producao,
    prod_media,
    participacao_nacional = total_producao / sum(total_producao, na.rm = TRUE) * 100
  ),
  by = .(sigla_uf, sigla_uf_nome, produto_grupo)
]
gold_ranking_estados[
  ,
  `:=`(
    rank_producao      = frank(-total_producao, ties.method = "min"),
    rank_produtividade = frank(-prod_media,      ties.method = "min")
  ),
  by = produto_grupo
]
setorder(gold_ranking_estados, produto_grupo, rank_producao)

# GOLD 3: Perfil regional
gold_perfil_regional <- silver_municipio_ano[
  ,
  .(
    producao_total        = sum(total_producao, na.rm = TRUE),
    area_media_municipio  = mean(total_area_colhida, na.rm = TRUE),
    produtividade_mediana = median(prod_media, na.rm = TRUE),
    municipios_ativos     = uniqueN(id_municipio)
  ),
  by = .(regiao, produto_grupo)
]
gold_perfil_regional[
  ,
  especializacao_regional := producao_total / sum(producao_total, na.rm = TRUE) * 100,
  by = produto_grupo
]

# GOLD 4: Concentração (80% da produção)
gold_concentracao <- silver_municipio_ano[ano == ano_max]
gold_concentracao[
  ,
  producao_percent := total_producao / sum(total_producao, na.rm = TRUE) * 100,
  by = produto_grupo
]
setorder(gold_concentracao, produto_grupo, -total_producao)
gold_concentracao[
  ,
  cumul_pct := cumsum(total_producao) / sum(total_producao, na.rm = TRUE) * 100,
  by = produto_grupo
]
gold_concentracao <- gold_concentracao[
  cumul_pct <= 80,
  .(municipios_80pct_producao = .N),
  by = produto_grupo
]

# GOLD 5: Shift-share (primeiro x último ano)
ano_min <- min(silver_uf_ano$ano, na.rm = TRUE)
gold_shift_share <- dcast(
  silver_uf_ano[ano %in% c(ano_min, ano_max), .(total_producao), by = .(ano, sigla_uf, produto_grupo)],
  sigla_uf + produto_grupo ~ ano,
  value.var = "total_producao"
)
setnames(gold_shift_share, as.character(ano_min), paste0("ano_", ano_min))
setnames(gold_shift_share, as.character(ano_max), paste0("ano_", ano_max))
gold_shift_share[
  ,
  `:=`(
    crescimento_absoluto = get(paste0("ano_", ano_max)) - get(paste0("ano_", ano_min)),
    crescimento_pct      = (crescimento_absoluto / get(paste0("ano_", ano_min))) * 100
  )
]
setorder(gold_shift_share, -crescimento_absoluto)

# GOLD 6: Sustentabilidade (últimos 5 anos)
gold_sustentabilidade <- silver_uf_ano[
  ano >= ano_max - 5,
  .(
    eficiencia_terra_media = mean(prod_media, na.rm = TRUE),
    volatilidade_producao  = sd(total_producao, na.rm = TRUE) / mean(total_producao, na.rm = TRUE)
  ),
  by = .(regiao, produto_grupo)
]

# GOLD 7: Municípios emergentes
setDT(silver_completo)
calcular_emergentes <- function(dt, cultura) {
  dt_c <- dt[produto_grupo == cultura & ano >= ano_max - 5]
  emerg <- dt_c[, .(
    producao_inicial = first(quantidade_produzida),
    producao_final   = last(quantidade_produzida),
    prod_inicial     = first(produtividade_t_ha),
    prod_final       = last(produtividade_t_ha)
  ), by = .(id_municipio, id_municipio_nome, sigla_uf)]
  emerg[, `:=`(
    crescimento_producao_pct = (producao_final / producao_inicial - 1) * 100,
    ganho_produtividade      = prod_final - prod_inicial,
    produto_grupo            = cultura
  )]
  lim_ganho <- quantile(emerg$ganho_produtividade, 0.9, na.rm = TRUE)
  emerg <- emerg[crescimento_producao_pct > 50 | ganho_produtividade > lim_ganho]
  emerg <- emerg[order(-crescimento_producao_pct)][1:20]
  return(emerg)
}
gold_outliers_municipios <- rbindlist(
  list(
    calcular_emergentes(silver_completo, "Soja"),
    calcular_emergentes(silver_completo, "Milho"),
    calcular_emergentes(silver_completo, "Arroz")
  ), use.names = TRUE, fill = TRUE
)

# ---------------------------------------------------------------------------
# Salvar e exportar dados Gold
# ---------------------------------------------------------------------------
save_to_folder(gold_evolucao_nacional,   "gold", "gold_evolucao_temporal.csv")
save_to_folder(gold_ranking_estados,     "gold", "gold_ranking_estados.csv")
save_to_folder(gold_perfil_regional,     "gold", "gold_perfil_regional.csv")
save_to_folder(gold_concentracao,        "gold", "gold_indice_concentracao.csv")
save_to_folder(gold_shift_share,         "gold", "gold_shift_share_analysis.csv")
save_to_folder(gold_sustentabilidade,    "gold", "gold_indicadores_sustentabilidade.csv")
save_to_folder(gold_outliers_municipios, "gold", "gold_municipios_emergentes.csv")

# Exportar dados Gold para BigQuery dataset Gold
upload_to_bq(gold_evolucao_nacional,   dataset_gold, "gold_evolucao_temporal")
upload_to_bq(gold_ranking_estados,     dataset_gold, "gold_ranking_estados")
upload_to_bq(gold_perfil_regional,     dataset_gold, "gold_perfil_regional")
upload_to_bq(gold_concentracao,        dataset_gold, "gold_indice_concentracao")
upload_to_bq(gold_shift_share,         dataset_gold, "gold_shift_share_analysis")
upload_to_bq(gold_sustentabilidade,    dataset_gold, "gold_indicadores_sustentabilidade")
upload_to_bq(gold_outliers_municipios, dataset_gold, "gold_municipios_emergentes")

