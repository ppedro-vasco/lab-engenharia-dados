import transforms
from utils import BUCKET_SILVER, get_spark_session, save_warehouse


def main():
    spark = get_spark_session("OlistGoldLayer")
    df = spark.read.parquet(f"s3a://{BUCKET_SILVER}/orders")
    save_warehouse(transforms.orders_gold(df), "fact_orders")
    spark.stop()


if __name__ == "__main__":
    main()
