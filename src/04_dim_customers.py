import transforms
from utils import get_spark_session, read_raw, save_silver, save_warehouse


def main():
    spark = get_spark_session("OlistCustomersDim")
    df = transforms.customers(read_raw(spark, "olist_customers_dataset.csv"))
    save_silver(df, "customers")
    save_warehouse(df, "dim_customers")
    spark.stop()


if __name__ == "__main__":
    main()
