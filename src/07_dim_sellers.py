import transforms
from utils import get_spark_session, read_raw, save_silver, save_warehouse


def main():
    spark = get_spark_session("OlistSellersDim")
    df = transforms.sellers(
        read_raw(spark, "olist_sellers_dataset.csv"),
        read_raw(spark, "olist_geolocation_dataset.csv"))
    save_silver(df, "sellers")
    save_warehouse(df, "dim_sellers")
    spark.stop()


if __name__ == "__main__":
    main()
