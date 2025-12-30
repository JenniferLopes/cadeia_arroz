# Análise da Produção de Grãos no Brasil

## Ingestão via BigQuery, transformação em arquitetura Medallion e consumo de dados com R/dbplyr

Este projeto implementa um pipeline completo em arquitetura Medallion (Bronze, Silver e Gold) para análise de lavouras temporárias no Brasil (soja, milho e arroz), utilizando dados oficiais do IBGE PAM, ingestão via BigQuery, processamento em R e consumo de dados do BigQuery com o pacote dbplyr.

**Objetivos:**

-   organização de dados em camadas;

-   eficiência no uso de memória local;

-   integração R \<\> BigQuery;

-   boas práticas de processamento e consumo de dados em ambiente cloud.

## Relatório

Após a execução, há um relatório em Quarto que demonstra o consumo da camada Gold diretamente no BigQuery, utilizando dbplyr e coletando dados apenas no final.

Acesse o relatório no [link](https://jenniferlopes.quarto.pub/bigquery-pam/) configurado no projeto.

## Visão geral da arquitetura

**O pipeline é dividido em três camadas bem definidas:**

-   Bronze: ingestão e padronização mínima dos dados brutos;
-   Silver: limpeza, enriquecimento, classificação e agregações intermediárias;
-   Gold: métricas analíticas consolidadas para consumo e visualização.

Cada camada gera arquivos locais organizados por diretório e possui um dataset próprio no BigQuery.

## Estrutura do Repositório

```         
├── bronze
│   └── bronze_lavouras_raw.csv
├── silver
│   ├── silver_lavouras_arroz.csv
│   ├── silver_lavouras_milho.csv
│   ├── silver_lavouras_soja.csv
│   ├── silver_municipio_arroz.csv
│   ├── silver_municipio_milho.csv
│   ├── silver_municipio_soja.csv
│   ├── silver_uf_arroz.csv
│   ├── silver_uf_milho.csv
│   └── silver_uf_soja.csv
├── gold
│   ├── gold_evolucao_temporal.csv
│   ├── gold_indicadores_sustentabilidade.csv
│   ├── gold_indice_concentracao.csv
│   ├── gold_municipios_emergentes.csv
│   ├── gold_perfil_regional.csv
│   ├── gold_ranking_estados.csv
│   └── gold_shift_share_analysis.csv
├── relatorio
│   ├── estilo.css
│   └── relatorio_medallion_bigquery_final.qmd
├── script
│   └── pipeline_pam_final.R
└── README.md
```

## Fonte dos dados

IBGE – Pesquisa Agrícola Municipal (PAM), acessada via Base dos Dados. São analisadas as culturas de soja, milho e arroz.

## Execução

Execute o script principal:

``` r
source("script/pipeline_pam_final.R")
```

O pipeline executa as etapas Bronze, Silver e Gold e exporta os resultados para o BigQuery.
