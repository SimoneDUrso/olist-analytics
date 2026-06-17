from pyspark.sql import DataFrame


def extract_csv(spark, file_path: str) -> DataFrame:
    return (
        spark.read.format("csv")
        .option("header", True)
        .option("delimiter", ",")
        .option("quote", '"')
        .option("escape", '"')
        .option("multiLine", True)
        .option("mode", "PERMISSIVE")
        .load(file_path)
    )
