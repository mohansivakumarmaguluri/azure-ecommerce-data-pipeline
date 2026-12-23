stage = "@ecommerce_db.bronze.datalake_stage"

for f in files:
    table = f.split(".")[0].lower().replace("-", "_").replace(" ", "_")
    # Create the table from the file's header
    session.sql(f"""
        CREATE OR REPLACE TABLE {table}
        USING TEMPLATE (
            SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
            FROM TABLE(INFER_SCHEMA(
                LOCATION => '{stage}/{f}',
                FILE_FORMAT => 'csv_infer_fmt'))
        )
    """).collect()

    # Load the file into the table
    session.sql(f"""
        COPY INTO {table}
        FROM {stage}/{f}
        FILE_FORMAT = (FORMAT_NAME = 'csv_infer_fmt')
        MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
    """).collect()

    print(f"Loaded {f} into {table}")
