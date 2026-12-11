import transforms
from utils import get_spark_session, read_raw, save_silver, save_warehouse


def main():
    spark = get_spark_session("OlistItemsFact")
    df = transforms.items(read_raw(spark, "olist_order_items_dataset.csv"))
    save_silver(df, "items")
    save_warehouse(df, "fact_items")
    spark.stop()


if __name__ == "__main__":
    main()
