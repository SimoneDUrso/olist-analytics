from pyspark.sql import DataFrame
from pyspark.sql.functions import col, trim, when, to_timestamp, substring
from pyspark.sql.types import StringType


def transform_raw(df: DataFrame) -> DataFrame:
    # =========================
    # TRIM colonne
    # =========================
    for c in df.columns:
        df = df.withColumn(c, trim(col(c)))

    # =========================
    # Empty string -> NULL
    # =========================
    for c in df.columns:
        df = df.withColumn(
            c, when((col(c) == "") | (col(c).isNull()), None).otherwise(col(c))
        )

    # =========================
    # DATE parsing REVIEWS
    # =========================
    review_date_columns = ["review_creation_date", "review_answer_timestamp"]

    for c in review_date_columns:
        if c in df.columns:
            df = df.withColumn(c, to_timestamp(col(c), "yyyy-MM-dd HH:mm:ss"))

    # =========================
    # DATE parsing ORDERS
    # =========================
    order_date_columns = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]

    for c in order_date_columns:
        if c in df.columns:
            df = df.withColumn(c, to_timestamp(col(c), "yyyy-MM-dd HH:mm:ss"))

    # =========================
    # DATE parsing ORDER_ITEMS ✅
    # =========================
    if "shipping_limit_date" in df.columns:
        df = df.withColumn(
            "shipping_limit_date",
            to_timestamp(col("shipping_limit_date"), "yyyy-MM-dd HH:mm:ss"),
        )

    # =========================
    # CAST INT
    # =========================
    int_columns = [
        "review_score",
        "customer_zip_code_prefix",
        "order_item_id",
        "payment_sequential",
        "payment_installments",
        "product_name_lenght",
        "product_description_lenght",
        "product_photos_qty",
    ]

    for c in int_columns:
        if c in df.columns:
            df = df.withColumn(c, col(c).cast("int"))

    # =========================
    # CAST DECIMAL / DOUBLE
    # =========================
    double_columns = [
        "price",
        "freight_value",
        "payment_value",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
        "geolocation_lat",
        "geolocation_lng",
    ]

    for c in double_columns:
        if c in df.columns:
            df = df.withColumn(c, col(c).cast("double"))

    # =========================
    # FILTRI SPECIFICI REVIEWS
    # =========================
    if "review_creation_date" in df.columns:
        df = df.filter(col("review_creation_date").isNotNull())

    if "review_score" in df.columns:
        df = df.filter(col("review_score").isNotNull())

    # =========================
    # FILTRO CUSTOMERS
    # =========================
    if "customer_id" in df.columns:
        required_customers = [
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        ]
        for c in required_customers:
            if c in df.columns:
                df = df.filter(col(c).isNotNull())

    # =========================
    # FILTRO ORDER_ITEMS
    # =========================
    if "order_item_id" in df.columns and "shipping_limit_date" in df.columns:
        required_order_items = [
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            "price",
            "freight_value",
        ]
        for c in required_order_items:
            if c in df.columns:
                df = df.filter(col(c).isNotNull())

    # =========================
    # FILTRO ORDER_PAYMENTS
    # =========================
    if "payment_sequential" in df.columns and "payment_type" in df.columns:
        required_payments = [
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
        ]
        for c in required_payments:
            if c in df.columns:
                df = df.filter(col(c).isNotNull())

    # =========================
    # DEDUPLICA
    # =========================
    if "review_id" in df.columns:
        df = df.dropDuplicates(["review_id"])

    if "seller_id" in df.columns and len(df.columns) == 4:
        df = df.dropDuplicates(["seller_id"])

    if "customer_id" in df.columns:
        df = df.dropDuplicates(["customer_id"])

    if "order_id" in df.columns and "payment_sequential" in df.columns:
        df = df.dropDuplicates(["order_id", "payment_sequential"])

    if "order_id" in df.columns and "order_item_id" in df.columns:
        df = df.dropDuplicates(["order_id", "order_item_id"])

    if "order_id" in df.columns and "customer_id" in df.columns:
        df = df.dropDuplicates(["order_id"])

    if "product_id" in df.columns and "product_category_name" in df.columns:
        df = df.dropDuplicates(["product_id"])

    # =========================
    # FIX STRINGHE UNIVERSALE
    # =========================
    for field in df.schema.fields:  # df.schema.fields è il modo di pyspark di entrare prima all'interno della struttura
        if isinstance(
            field.dataType, StringType
        ):  # del singolo dataframe e successivamente prendere tutte le colonne
            df = df.withColumn(field.name, substring(col(field.name), 1, 1000))

    return df
