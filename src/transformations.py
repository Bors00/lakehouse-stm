from pyspark.sql import Window
from pyspark.sql.functions import col, row_number, split


def clean_data(df, cols, table_id):
    df = df.withColumns({name: col(name).cast(dtype) for name, dtype in cols.items()})
    table_id = table_id if isinstance(table_id, list) else [table_id]
    df = df.dropna(subset=table_id)

    w = Window.partitionBy(*table_id).orderBy(
        col("ingestion_date").desc(), col("source_file").desc()
        )
    df = (df.withColumn("rn", row_number().over(w))
          .filter(col("rn") == 1)
          .drop("rn"))
    return df

def convert_time_to_sec(time_col):
    time_split = split(col(time_col), ":")
    return time_split[0].cast("integer") * 3600 + time_split[1].cast("integer") * 60 + time_split[2].cast("integer")