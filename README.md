# 🇧🇷 Olist End-to-End Data Pipeline

![Status](https://img.shields.io/badge/Status-Em_Desenvolvimento-yellow)
![Python](https://img.shields.io/badge/Python-3.10%2B-blue)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED)
![Spark](https://img.shields.io/badge/Apache_Spark-PySpark-E25A1C)

Um projeto prático de Engenharia de Dados simulando um ambiente de **Lakehouse** local.
O objetivo é ingerir, processar e analisar dados reais do E-commerce brasileiro (Dataset público da Olist), transformando dados brutos em insights de logística e vendas.

---

### 🏗️ Arquitetura da Solução

O projeto segue a arquitetura **Medalhão (Multi-hop)** dentro de um ambiente containerizado:

```mermaid
graph LR
    A[CSVs da Olist<br/>data/raw] -->|boto3| B[(MinIO<br/>landing-zone)]
    B -->|PySpark: tipos, seleção e joins| C[(MinIO<br/>processing-zone<br/>Parquet)]
    C --> D[(PostgreSQL<br/>fatos e dimensões)]
    D --> E[Dashboard Power BI]
```
### 🛠️ Tech Stack
- Linguagem: Python (testado com 3.12)
- Processamento: Apache Spark (PySpark 3.5)
- Armazenamento (Data Lake): MinIO (compatível com S3), buckets `landing-zone` e `processing-zone`
- Armazenamento (Data Warehouse): PostgreSQL 15
- Visualização: Power BI
- Infraestrutura: Docker e Docker Compose
- Orquestração: `src/pipeline.py`, que executa os scripts em sequência

### 🔄 Fluxo de Dados (Pipeline)
| Etapa | Script | O que faz |
| --- | --- | --- |
| 1. Ingestão | `01_ingestion.py` | Envia os CSVs de `data/raw` para o bucket `landing-zone` |
| 2. Pedidos (Silver) | `02_transform_silver.py` | Converte a data da compra e grava em Parquet |
| 3. `fact_orders` | `03_gold_layer.py` | Calcula `delivery_delay_days` (entrega real menos estimada; positivo é atraso) |
| 4. `dim_customers` | `04_dim_customers.py` | Seleciona e renomeia colunas de clientes |
| 5. `dim_products` | `05_dim_products.py` | Produtos e categoria; sem categoria vira "outros" |
| 6. `fact_items` | `06_fact_items.py` | Itens vendidos, preço e frete |
| 7. `dim_sellers` | `07_dim_sellers.py` | Cruza vendedores com a latitude e longitude média do CEP |

Todas as tabelas são recriadas a cada execução (carga completa).

### 🚀 Como Executar
#### Pré-requisitos
- Docker e Docker Compose
- Python 3.10 a 3.12
- Java 17 (exigido pelo Spark)
- Linux, macOS ou WSL
- O dataset público [Brazilian E-Commerce da Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (não está no repositório)

### Passo a Passo
#### Clone o repositório:
```bash
git clone https://github.com/ppedro-vasco/lab-engenharia-dados.git
cd lab-engenharia-dados
```
#### Coloque os CSVs em `data/raw/`
São usados os arquivos de pedidos, itens, clientes, produtos, vendedores e geolocalização (`olist_*_dataset.csv`).

#### Suba a infraestrutura:
```bash
docker compose up -d
```
O PostgreSQL fica em `localhost:5433` e o console do MinIO em `localhost:9001`.

> Se o download da imagem `minio/minio` falhar com `pull access denied`, crie um `docker-compose.override.yaml` com uma imagem alternativa:
> ```yaml
> services:
>   minio:
>     image: cgr.dev/chainguard/minio:latest
>     user: "0"
> ```

#### Prepare o ambiente Python:
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```
#### Execute o Pipeline (a partir da raiz):
```bash
python src/pipeline.py
```
Na primeira execução o Spark baixa os conectores de S3 e PostgreSQL, o que leva alguns minutos.

As credenciais fixas no código e no Compose (`admin`, `minioadmin`) servem só para o laboratório local.

### 📊 Modelagem de Dados (Gold)
O Data Warehouse tem tabelas de fatos e dimensões para as análises de BI:

#### Fatos:
- `fact_orders`: pedidos, datas e dias de atraso.
- `fact_items`: itens vendidos, preço e frete.

#### Dimensões:
- `dim_customers`: dados dos clientes.
- `dim_products`: produtos e categorias.
- `dim_sellers`: vendedores com latitude e longitude.

### ⚠️ Limitações
- Sem testes automatizados nem checagem de qualidade dos dados.
- Alguns scripts apenas imprimem o erro de leitura ou gravação e terminam como sucesso, então o `pipeline.py` não para nesses casos. Vale conferir o log.
- Sem chaves primárias ou estrangeiras no PostgreSQL.

### 📈 Próximos Passos (Roadmap)
- [x] Ingestão e Processamento Batch (Spark)
- [x] Modelagem Dimensional (Star Schema)
- [x] Enriquecimento de Dados (Geolocalização)
- [x] Dashboards no Power BI 
##### Em Breve
- [ ] Testes de Qualidade de Dados (Great Expectations)
- [ ] Orquestração com Apache Airflow
- [ ] Fazer o pipeline falhar quando uma etapa falhar

##### Dashboard
![Visão Geral do Dashboard](./dashboard/img/Dashboard-Analítico-de-Logística-e-Vendas-Power-BI.gif)


##### Desenvolvido por Pedro Vasconcelos [ppedro-vasco] como parte de um laboratório prático de Engenharia de Dados.
