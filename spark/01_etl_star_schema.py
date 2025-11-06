from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number, expr
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("ETL to Star Schema")
    .config("spark.jars", "/opt/spark/jars/postgresql-42.6.0.jar")
    .getOrCreate()
)

pg_url = "jdbc:postgresql://postgres:5432/bigdata_lab2"
pg_props = {
    "user":     "postgres",
    "password": "postgres",
    "driver":   "org.postgresql.Driver"
}

staging_df = (
    spark.read
    .format("jdbc")
    .option("url",     pg_url)
    .option("dbtable", "mock_data")
    .option("user",    pg_props["user"])
    .option("password",pg_props["password"])
    .option("driver",  pg_props["driver"])
    .load()
)

def load_dim(source_df, partition_column, order_column, selected_columns, rename_map, target_table):
    partition_window = Window.partitionBy(partition_column).orderBy(order_column)
    dimension_df = (
        source_df
        .select(partition_column, order_column, *selected_columns)
        .withColumn("rn", row_number().over(partition_window))
        .filter(col("rn") == 1)
        .drop("rn", order_column)
    )
    for old_name, new_name in rename_map.items():
        dimension_df = dimension_df.withColumnRenamed(old_name, new_name)
    dimension_df.write \
        .mode("append") \
        .jdbc(pg_url, target_table, properties=pg_props)


load_dim(
    staging_df,
    partition_column="sale_customer_id",
    order_column="sale_date",
    selected_columns=[
        "customer_first_name","customer_last_name",
        "customer_age","customer_email",
        "customer_country","customer_postal_code"
    ],
    rename_map={
        "sale_customer_id":    "customer_id",
        "customer_first_name": "first_name",
        "customer_last_name":  "last_name",
        "customer_age":        "age",
        "customer_email":      "email",
        "customer_country":    "country",
        "customer_postal_code":"postal_code"
    },
    target_table="dim_customer"
)

load_dim(
    staging_df,
    partition_column="sale_seller_id",
    order_column="sale_date",
    selected_columns=[
        "seller_first_name","seller_last_name",
        "seller_email","seller_country",
        "seller_postal_code"
    ],
    rename_map={
        "sale_seller_id":    "seller_id",
        "seller_first_name": "first_name",
        "seller_last_name":  "last_name",
        "seller_email":      "email",
        "seller_country":    "country",
        "seller_postal_code":"postal_code"
    },
    target_table="dim_seller"
)

load_dim(
    staging_df,
    partition_column="sale_product_id",
    order_column="sale_date",
    selected_columns=[
        "product_name","product_category","product_weight",
        "product_color","product_size","product_brand",
        "product_material","product_description",
        "product_rating","product_reviews",
        "product_release_date","product_expiry_date",
        "product_price"
    ],
    rename_map={
        "sale_product_id":      "product_id",
        "product_name":         "name",
        "product_category":     "category",
        "product_weight":       "weight",
        "product_color":        "color",
        "product_size":         "size",
        "product_brand":        "brand",
        "product_material":     "material",
        "product_description":  "description",
        "product_rating":       "rating",
        "product_reviews":      "reviews",
        "product_release_date": "release_date",
        "product_expiry_date":  "expiry_date",
        "product_price":        "unit_price"
    },
    target_table="dim_product"
)

load_dim(
    staging_df,
    partition_column="store_name",
    order_column="sale_date",
    selected_columns=[
        "store_location","store_city","store_state",
        "store_country","store_phone","store_email"
    ],
    rename_map={
        "store_name":     "name",
        "store_location": "location",
        "store_city":     "city",
        "store_state":    "state",
        "store_country":  "country",
        "store_phone":    "phone",
        "store_email":    "email"
    },
    target_table="dim_store"
)

load_dim(
    staging_df,
    partition_column="supplier_name",
    order_column="sale_date",
    selected_columns=[
        "supplier_contact","supplier_email","supplier_phone",
        "supplier_address","supplier_city","supplier_country"
    ],
    rename_map={
        "supplier_name":    "name",
        "supplier_contact": "contact",
        "supplier_email":   "email",
        "supplier_phone":   "phone",
        "supplier_address": "address",
        "supplier_city":    "city",
        "supplier_country": "country"
    },
    target_table="dim_supplier"
)

date_dimension_df = (
    staging_df
    .select("sale_date")
    .distinct()
    .withColumn("year",    expr("year(sale_date)"))
    .withColumn("quarter", expr("quarter(sale_date)"))
    .withColumn("month",   expr("month(sale_date)"))
    .withColumn("day",     expr("day(sale_date)"))
    .withColumn("weekday", expr("dayofweek(sale_date)"))
)
date_dimension_df.write \
    .mode("append") \
    .jdbc(pg_url, "dim_date", properties=pg_props)

customer_dim_df = spark.read.jdbc(pg_url, "dim_customer", properties=pg_props)
seller_dim_df   = spark.read.jdbc(pg_url, "dim_seller",   properties=pg_props)
product_dim_df  = spark.read.jdbc(pg_url, "dim_product",  properties=pg_props)
store_dim_df    = spark.read.jdbc(pg_url, "dim_store",    properties=pg_props)
supplier_dim_df = spark.read.jdbc(pg_url, "dim_supplier", properties=pg_props)
date_dim_df     = spark.read.jdbc(pg_url, "dim_date",     properties=pg_props)

sales_fact_df = (
    staging_df
    .join(date_dim_df,     staging_df.sale_date        == date_dim_df.sale_date)
    .join(customer_dim_df, staging_df.sale_customer_id == customer_dim_df.customer_id)
    .join(seller_dim_df,   staging_df.sale_seller_id   == seller_dim_df.seller_id)
    .join(product_dim_df,  staging_df.sale_product_id  == product_dim_df.product_id)
    .join(store_dim_df,    staging_df.store_name       == store_dim_df.name)
    .join(supplier_dim_df, staging_df.supplier_name    == supplier_dim_df.name)
    .select(
        date_dim_df.date_sk.alias("date_sk"),
        customer_dim_df.customer_sk.alias("customer_sk"),
        seller_dim_df.seller_sk.alias("seller_sk"),
        product_dim_df.product_sk.alias("product_sk"),
        store_dim_df.store_sk.alias("store_sk"),
        supplier_dim_df.supplier_sk.alias("supplier_sk"),
        col("sale_quantity"),
        col("sale_total_price"),
        col("unit_price")
    )
)
sales_fact_df.write \
    .mode("append") \
    .jdbc(pg_url, "fact_sales", properties=pg_props)

spark.stop()