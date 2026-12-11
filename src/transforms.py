"""Regras de transformação e de qualidade.

Só recebem e devolvem DataFrames: não leem nem gravam nada, por isso dá para
testar com um Spark local (ver tests/).
"""
from pyspark.sql.functions import avg, col, datediff, lit, to_date


def orders_silver(df):
    return df.withColumn("order_purchase_timestamp", to_date(col("order_purchase_timestamp")))


def orders_gold(df):
    # Positivo é atraso; negativo é entrega antes do prazo; nulo é não entregue
    return df.withColumn(
        "delivery_delay_days",
        datediff(col("order_delivered_customer_date"), col("order_estimated_delivery_date")))


def customers(df):
    return df.selectExpr(
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix as zip_code",
        "customer_city as city",
        "customer_state as state")


def products(df):
    return (df.selectExpr("product_id", "product_category_name as category_name")
            .fillna({"category_name": "outros"}))


def items(df):
    return df.select(
        col("order_id"),
        col("order_item_id"),
        col("product_id"),
        col("seller_id"),
        col("price").cast("double"),
        col("freight_value").cast("double"))


def sellers(df_sellers, df_geo):
    # A base de geolocalização repete CEPs. Sem tirar a média antes,
    # o join multiplicaria as linhas de vendedores.
    geo = (df_geo.groupBy("geolocation_zip_code_prefix")
           .agg(avg("geolocation_lat").alias("seller_lat"),
                avg("geolocation_lng").alias("seller_lng")))
    return (df_sellers
            .join(geo, df_sellers.seller_zip_code_prefix == geo.geolocation_zip_code_prefix, "left")
            .select("seller_id", "seller_city", "seller_state", "seller_lat", "seller_lng")
            .withColumn("country", lit("Brazil")))


KEYS = {
    "fact_orders": ["order_id"],
    "fact_items": ["order_id", "order_item_id"],
    "dim_customers": ["customer_id"],
    "dim_products": ["product_id"],
    "dim_sellers": ["seller_id"],
}

REFERENCES = [
    ("fact_orders", "customer_id", "dim_customers"),
    ("fact_items", "order_id", "fact_orders"),
    ("fact_items", "product_id", "dim_products"),
    ("fact_items", "seller_id", "dim_sellers"),
]


def quality_failures(tables):
    """Recebe {nome: DataFrame} e devolve a lista de problemas (vazia se está tudo certo)."""
    failures = []

    for name, keys in KEYS.items():
        df = tables[name]
        total = df.count()
        if total == 0:
            failures.append(f"{name}: tabela vazia")
        elif df.dropna(subset=keys).dropDuplicates(keys).count() != total:
            failures.append(f"{name}: chave repetida ou nula ({', '.join(keys)})")

    for name, key, target in REFERENCES:
        orphans = tables[name].join(tables[target], key, "left_anti").count()
        if orphans:
            failures.append(f"{name}: {orphans} linha(s) sem correspondência em {target}")

    bad_values = tables["fact_items"].filter(
        col("price").isNull() | col("freight_value").isNull()
        | (col("price") < 0) | (col("freight_value") < 0)).count()
    if bad_values:
        failures.append(f"fact_items: {bad_values} linha(s) com preço ou frete nulo ou negativo")

    return failures
