import transforms
from utils import get_spark_session, read_raw, save_silver, save_warehouse


def main():
    spark = get_spark_session("OlistProductsDim")
    df = transforms.products(read_raw(spark, "olist_products_dataset.csv"))
    save_silver(df, "products")
    save_warehouse(df, "dim_products")
    spark.stop()


if __name__ == "__main__":
    main()
