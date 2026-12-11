import datetime as dt

import transforms


def linhas(df, chave):
    return {r[chave]: r.asDict() for r in df.collect()}


def test_data_da_compra_vira_data_sem_hora(spark):
    df = spark.createDataFrame(
        [("p1", dt.datetime(2018, 3, 5, 23, 40))],
        "order_id string, order_purchase_timestamp timestamp")
    assert transforms.orders_silver(df).first()["order_purchase_timestamp"] == dt.date(2018, 3, 5)


def test_atraso_positivo_negativo_e_sem_entrega(spark):
    estimada = dt.datetime(2018, 3, 10)
    df = spark.createDataFrame(
        [("atrasado", dt.datetime(2018, 3, 13), estimada),
         ("adiantado", dt.datetime(2018, 3, 8), estimada),
         ("nao_entregue", None, estimada)],
        "order_id string, order_delivered_customer_date timestamp, order_estimated_delivery_date timestamp")
    saida = linhas(transforms.orders_gold(df), "order_id")
    assert saida["atrasado"]["delivery_delay_days"] == 3
    assert saida["adiantado"]["delivery_delay_days"] == -2
    assert saida["nao_entregue"]["delivery_delay_days"] is None


def test_produto_sem_categoria_vira_outros(spark):
    df = spark.createDataFrame(
        [("a", "brinquedos"), ("b", None)],
        "product_id string, product_category_name string")
    saida = linhas(transforms.products(df), "product_id")
    assert saida["a"]["category_name"] == "brinquedos"
    assert saida["b"]["category_name"] == "outros"


def test_cep_repetido_na_geolocalizacao_nao_duplica_vendedor(spark):
    sellers = spark.createDataFrame(
        [("v1", 100, "juiz de fora", "MG"), ("v2", 999, "sem geo", "SP")],
        "seller_id string, seller_zip_code_prefix int, seller_city string, seller_state string")
    geo = spark.createDataFrame(
        [(100, -21.0, -43.0), (100, -22.0, -44.0)],
        "geolocation_zip_code_prefix int, geolocation_lat double, geolocation_lng double")
    df = transforms.sellers(sellers, geo)
    assert df.count() == 2
    saida = linhas(df, "seller_id")
    assert (saida["v1"]["seller_lat"], saida["v1"]["seller_lng"]) == (-21.5, -43.5)
    assert saida["v2"]["seller_lat"] is None  # vendedor sem CEP conhecido continua na dimensão


def modelo(spark, **trocas):
    tabelas = {
        "fact_orders": spark.createDataFrame([("p1", "c1")], "order_id string, customer_id string"),
        "fact_items": spark.createDataFrame(
            [("p1", 1, "prod1", "v1", 10.0, 2.0)],
            "order_id string, order_item_id int, product_id string, seller_id string, "
            "price double, freight_value double"),
        "dim_customers": spark.createDataFrame([("c1",)], "customer_id string"),
        "dim_products": spark.createDataFrame([("prod1",)], "product_id string"),
        "dim_sellers": spark.createDataFrame([("v1",)], "seller_id string"),
    }
    tabelas.update(trocas)
    return tabelas


def test_modelo_integro_passa_na_qualidade(spark):
    assert transforms.quality_failures(modelo(spark)) == []


def test_qualidade_acusa_chave_repetida_e_referencia_quebrada(spark):
    ruim = modelo(
        spark,
        dim_customers=spark.createDataFrame([("c9",), ("c9",)], "customer_id string"))
    falhas = transforms.quality_failures(ruim)
    assert "dim_customers: chave repetida ou nula (customer_id)" in falhas
    assert "fact_orders: 1 linha(s) sem correspondência em dim_customers" in falhas


def test_qualidade_acusa_tabela_vazia_e_preco_negativo(spark):
    ruim = modelo(
        spark,
        dim_sellers=spark.createDataFrame([], "seller_id string"),
        fact_items=spark.createDataFrame(
            [("p1", 1, "prod1", "v1", -1.0, 2.0)],
            "order_id string, order_item_id int, product_id string, seller_id string, "
            "price double, freight_value double"))
    falhas = transforms.quality_failures(ruim)
    assert "dim_sellers: tabela vazia" in falhas
    assert "fact_items: 1 linha(s) com preço ou frete nulo ou negativo" in falhas
