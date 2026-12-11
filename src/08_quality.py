import sys

import transforms
from utils import get_spark_session, read_warehouse


def main():
    spark = get_spark_session("OlistQuality")
    tables = {name: read_warehouse(spark, name) for name in transforms.KEYS}
    failures = transforms.quality_failures(tables)
    spark.stop()

    if failures:
        print("!!! Qualidade reprovada:")
        for failure in failures:
            print(f"    - {failure}")
        sys.exit(1)

    print("--> Qualidade ok: chaves, referências e valores conferidos.")


if __name__ == "__main__":
    main()
