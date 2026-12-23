from snowflake.snowpark.context import get_active_session

session = get_active_session()
session.sql("USE SCHEMA ECOMMERCE_DB.BRONZE").collect()

from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, lit, when, trim, upper, initcap, coalesce, to_date, dayname

TABLES = ["Dim_Campaign", "Dim_Customer", "Dim_Date", "Dim_Delivery", "Dim_Location",
          "Dim_OrderStatus", "Dim_Payment", "Dim_Product", "Fact_Ecommerce_Sales"]

FILL_UNKNOWN = {"Dim_Campaign": ["campaign_name", "channel"], "Dim_Customer": ["customer_segment", "city"],
                "Dim_Delivery": ["courier_partner"], "Dim_Location": ["region", "city"],
                "Dim_Payment": ["payment_provider"], "Dim_Product": ["product_name", "category"]}

INT_COLS = {"Dim_Campaign": ["campaign_key"], "Dim_Customer": ["customer_key"], "Dim_Delivery": ["delivery_key"],
            "Dim_Location": ["location_key"], "Dim_OrderStatus": ["order_status_key"],
            "Dim_Payment": ["payment_key"], "Dim_Product": ["product_key"],
            "Fact_Ecommerce_Sales": ["customer_key", "product_key", "location_key", "payment_key",
                                     "campaign_key", "delivery_key", "order_status_key"]}

FLOAT_COLS = {"Dim_Campaign": ["budget"], "Dim_Product": ["unit_cost", "list_price"],
              "Fact_Ecommerce_Sales": ["gross_sales", "discount_amount", "total_cost", "gross_profit",
                                       "shipping_fee_allocated", "tax_allocated"]}

MONTHS = ["January", "February", "March", "April", "May", "June", "July",
          "August", "September", "October", "November", "December"]
DAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


def clean_table(session, name):
    df = session.table(name)

    # Uppercase column names, trim text, blanks and 'NONE' to NULL, remove duplicates
    cols = []
    for c in df.columns:
        v = trim(col(c).cast("string"))
        new_name = c.strip('"').upper()
        cols.append(when((v == lit("")) | (upper(v) == lit("NONE")), lit(None)).otherwise(v).alias(new_name))
    df = df.select(cols).drop_duplicates()

    for c in INT_COLS.get(name, []):
        df = df.with_column(c, col(c).cast("double").cast("int"))
    for c in FLOAT_COLS.get(name, []):
        df = df.with_column(c, col(c).cast("double"))
    for c in FILL_UNKNOWN.get(name, []):
        value = initcap(col(c)) if c == "city" else col(c)
        df = df.with_column(c, coalesce(value, lit("Unknown")))

    # Table-specific fixes
    if name == "Dim_OrderStatus":
        df = df.with_column("order_status", coalesce(col("order_status"), col("status_group")))

    if name == "Dim_Date":
        month, weekday = col("month_name"), col("weekday")
        for number, full in enumerate(MONTHS, 1):
            month = coalesce(month, when(col("month_number").cast("int") == lit(number), lit(full)))
        for full in DAYS:
            weekday = coalesce(weekday, when(dayname(to_date(col("date"))) == lit(full[:3]), lit(full)))
        df = df.with_column("month_name", month).with_column("weekday", weekday)

    if name == "Fact_Ecommerce_Sales":
        price = when(col("unit_price") == lit("?"), lit(None)).otherwise(col("unit_price")).cast("double")
        df = (df.with_column("customer_key", when(col("customer_key") == lit(999999), lit(None))
                             .otherwise(col("customer_key")))
                .with_column("quantity", when(col("quantity") == lit("two"), lit("2"))
                             .otherwise(col("quantity")).cast("int"))
                .with_column("unit_price", coalesce(price, col("gross_sales") / col("quantity")))
                .with_column("net_sales", col("gross_sales") - col("discount_amount"))
                .with_column("is_negative_qty", col("quantity") < lit(0)))
    return df


def main(session: Session):
    session.sql("CREATE SCHEMA IF NOT EXISTS GOLD").collect()
    summary = []
    for name in TABLES:
        clean_table(session, name).write.mode("overwrite").save_as_table(f"GOLD.CLEAN_{name}")
        summary.append((name, int(session.table(name).count()), int(session.table(f"GOLD.CLEAN_{name}").count())))
    return session.create_dataframe(summary, schema=["table_name", "rows_before", "rows_after"])
