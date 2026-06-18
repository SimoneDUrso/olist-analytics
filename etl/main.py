# Crea e gestisce la sessione Spark, ovvero il motore principale che esegue l'intera pipeline ETL
from pyspark.sql import SparkSession

# Permette di referenziare e manipolare le colonne dei DataFrame Spark
from pyspark.sql.functions import col

# Importa la funzione che legge ed estrae i dati dai file CSV
from etl_extract import extract_csv

# Importa la funzione che pulisce, normalizza e trasforma i dati grezzi
from etl_transform import transform_raw

# Importa la funzione che carica i dati trasformati su Oracle tramite JDBC
from etl_load import load_to_oracle

# Permette di leggere le variabili d'ambiente definite nel file .env
from dotenv import load_dotenv

# Libreria standard di Python per interagire con il sistema operativo (percorsi, variabili d'ambiente, file, cartelle)
import os

# Libreria che permette di cercare file e cartelle tramite pattern (wildcard)
import glob

# Libreria utilizzata per copiare, spostare, rinominare ed eliminare file e directory
import shutil

# Libreria utilizzata per registrare eventi, informazioni, warning ed errori all'interno di un file di log
import logging

load_dotenv()

DATA_FOLDER = "/app/data/raw"
PROCESSED_FOLDER = os.getenv("DATA_PROCESSED_PATH", "/app/data/processed")
LOG_FILE = "/app/etl/etl.log"

# =========================
# LOGGING SETUP
# =========================
# Configura il sistema di logging dell'applicazione.
# Tutti i messaggi generati dal logger verranno salvati nel file etl.log.
logging.basicConfig(
    # Imposta il livello minimo di log da registrare.
    # INFO salva i messaggi informativi, WARNING, ERROR e CRITICAL.
    # I messaggi DEBUG invece vengono ignorati.
    level=logging.INFO,
    # Definisce il formato di ogni riga del file di log.
    # %(asctime)s  -> data e ora del messaggio
    # %(levelname)s -> livello del log (INFO, WARNING, ERROR, ...)
    # %(message)s  -> il messaggio vero e proprio
    format="%(asctime)s - %(levelname)s - %(message)s",
    # Definisce la destinazione del log.
    # FileHandler scrive tutti i log all'interno del file etl.log.
    # encoding='utf-8' permette di salvare correttamente caratteri speciali e emoji.
    handlers=[logging.FileHandler(LOG_FILE, encoding="utf-8")],
    # Forza la riconfigurazione del logger.
    # Se esiste già una configurazione precedente, viene sovrascritta.
    force=True,
)

# Crea un oggetto logger chiamato "olist_etl".
# Questo oggetto verrà utilizzato nel resto del progetto per scrivere messaggi nel file di log.
logger = logging.getLogger("olist_etl")


# =========================
# EXPORT CSV SINGOLO
# =========================
def export_to_single_csv(df, final_csv_path: str):
    """
    Esporta un DataFrame Spark in un singolo file CSV.
    Spark scrive prima in una cartella temporanea, poi rinominiamo il file.
    """

    temp_dir = final_csv_path.replace(".csv", "_tmp")

    # Cleanup
    if os.path.exists(temp_dir):
        shutil.rmtree(temp_dir)

    if os.path.exists(final_csv_path):
        os.remove(final_csv_path)

    # Write Spark output
    (
        df.coalesce(1)
        .write.mode("overwrite")
        .option("header", True)
        .option("emptyValue", "")
        .csv(temp_dir)
    )

    # Trova file part-*
    part_files = [
        f for f in glob.glob(os.path.join(temp_dir, "part-*")) if not f.endswith(".crc")
    ]

    if not part_files:
        raise FileNotFoundError(f"Nessun file CSV trovato in {temp_dir}")

    # Move file
    shutil.move(part_files[0], final_csv_path)

    # Cleanup temp dir
    shutil.rmtree(temp_dir, ignore_errors=True)


def main():
    JDBC_JAR = "/app/etl/jars/ojdbc11-23.9.0.25.07.jar"

    spark = (
        SparkSession.builder.appName("Olist Raw ETL")
        .config("spark.jars", JDBC_JAR)
        .config("spark.driver.extraClassPath", JDBC_JAR)
        .config("spark.executor.extraClassPath", JDBC_JAR)
        .getOrCreate()
    )

    print("🚀 Spark avviato")
    logger.info("Spark avviato")

    csv_files = [
        "olist_sellers_dataset.csv",
        "olist_geolocation_dataset.csv",
        "olist_order_reviews_dataset.csv",
        "olist_products_dataset.csv",
        "olist_orders_dataset.csv",
        "olist_customers_dataset.csv",
        "olist_order_items_dataset.csv",
        "olist_order_payments_dataset.csv",
    ]

    failed_tables = []

    try:
        for csv_file in csv_files:
            table_name = csv_file.replace(".csv", "").upper()
            dataset_name = csv_file.replace(".csv", "")
            file_path = f"{DATA_FOLDER}/{csv_file}"
            processed_file_path = f"{PROCESSED_FOLDER}/{dataset_name}.csv"

            print(f"\n📥 Lettura {csv_file}")
            logger.info(f"Inizio elaborazione file: {csv_file} | Tabella: {table_name}")

            try:
                # =========================
                # EXTRACT
                # =========================
                df = extract_csv(spark, file_path)

                print("Schema originale:")
                df.printSchema()

                initial_count = df.count()
                print(f"Righe iniziali: {initial_count}")
                logger.info(f"{table_name} - Righe iniziali: {initial_count}")

                # =========================
                # TRANSFORM
                # =========================
                df = transform_raw(df)

                cleaned_count = df.count()
                print(f"Righe dopo cleaning: {cleaned_count}")
                logger.info(f"{table_name} - Righe dopo cleaning: {cleaned_count}")

                if "review_creation_date" in df.columns:
                    null_reviews = df.filter(
                        col("review_creation_date").isNull()
                    ).count()
                    print("NULL review_creation_date:", null_reviews)

                    if null_reviews > 0:
                        logger.warning(
                            f"{table_name} - review_creation_date NULL: {null_reviews}"
                        )
                    else:
                        logger.info(f"{table_name} - review_creation_date NULL: 0")

                print("Schema trasformato:")
                df.printSchema()
                logger.info(f"{table_name} - Schema trasformato pronto")

                # =========================
                # EXPORT CSV TRASFORMATI
                # =========================
                print(f"💾 Esportazione CSV trasformato in {processed_file_path}")
                logger.info(
                    f"{table_name} - Inizio export CSV in {processed_file_path}"
                )

                export_to_single_csv(df, processed_file_path)

                print(f"✅ CSV trasformato salvato: {processed_file_path}")
                logger.info(f"{table_name} - CSV trasformato salvato correttamente")

                # =========================
                # LOAD ORACLE
                # =========================
                print(f"🛢️ Caricamento {table_name}")
                logger.info(f"{table_name} - Inizio load su Oracle")

                load_to_oracle(df, table_name)

                print(f"✅ {table_name} caricata correttamente")
                logger.info(f"{table_name} - Caricata correttamente")

            except Exception as e:
                print(f"❌ ERRORE su {table_name}")
                print(f"Tipo errore: {type(e).__name__}")
                print(f"Messaggio: {str(e)}")

                logger.exception(f"Errore durante l'elaborazione di {table_name}")

                failed_tables.append(
                    {
                        "table": table_name,
                        "error_type": type(e).__name__,
                        "message": str(e),
                    }
                )

                continue

        print("✅ ETL completato")
        logger.info("ETL completato")

        print("\n============================")
        print("📋 RIEPILOGO ETL")
        print("============================")
        logger.info("===== RIEPILOGO ETL =====")

        if failed_tables:
            print("⚠️ Alcune tabelle NON sono state caricate:")
            logger.warning("Alcune tabelle NON sono state caricate")

            for err in failed_tables:
                print(f"- {err['table']} → {err['error_type']}: {err['message']}")
                logger.warning(
                    f"{err['table']} -> {err['error_type']}: {err['message']}"
                )
        else:
            print("✅ Tutte le tabelle sono state caricate correttamente")
            logger.info("Tutte le tabelle sono state caricate correttamente")

        print("\nHOST:", os.getenv("ORACLE_HOST"))
        print("PORT:", os.getenv("ORACLE_PORT"))
        print("SERVICE:", os.getenv("ORACLE_SERVICE"))
        print("USER:", os.getenv("ORACLE_USER"))
        print("RAW_PATH:", os.getenv("DATA_RAW_PATH"))
        print("PROCESSED_PATH:", PROCESSED_FOLDER)

        logger.info(f"HOST: {os.getenv('ORACLE_HOST')}")
        logger.info(f"PORT: {os.getenv('ORACLE_PORT')}")
        logger.info(f"SERVICE: {os.getenv('ORACLE_SERVICE')}")
        logger.info(f"USER: {os.getenv('ORACLE_USER')}")
        logger.info(f"RAW_PATH: {os.getenv('DATA_RAW_PATH')}")
        logger.info(f"PROCESSED_PATH: {PROCESSED_FOLDER}")

    finally:
        print("\n🛑 Arresto Spark...")
        logger.info("Arresto Spark...")
        spark.stop()
        print("✅ Spark fermato")
        logger.info("Spark fermato")


if __name__ == "__main__":
    main()
