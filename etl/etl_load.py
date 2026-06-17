import os


def load_to_oracle(df, table_name):
    print(f"📦 {table_name} COUNT:", df.count())

    jdbc_url = (
        f"jdbc:oracle:thin:@//{os.getenv('ORACLE_HOST')}:"
        f"{os.getenv('ORACLE_PORT')}/"
        f"{os.getenv('ORACLE_SERVICE')}"
    )

    print(f"🔗 Connessione a: {jdbc_url}")
    print(f"📦 Scrittura tabella: {table_name}")

    try:
        (
            df.write.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", table_name)
            .option("user", os.getenv("ORACLE_USER"))
            .option("password", os.getenv("ORACLE_PASSWORD"))
            .option("driver", "oracle.jdbc.OracleDriver")
            .option("truncate", "true")
            .mode("overwrite")
            .save()
        )

    except Exception as e:
        raise RuntimeError(
            f"Errore durante il load della tabella {table_name}: {str(e)}"
        )
