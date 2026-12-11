import transforms
from utils import get_spark_session, read_raw, save_silver


def main():
    spark = get_spark_session("OlistProcessing")
    df = transforms.orders_silver(read_raw(spark, "olist_orders_dataset.csv"))
    save_silver(df, "orders")
    spark.stop()


if __name__ == "__main__":
    main()
