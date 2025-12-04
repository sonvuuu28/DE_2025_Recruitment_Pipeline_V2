from pyspark.sql.functions import *


# ============================
# Lớp Cassandra
# ============================
class Cassandra:
    # ----------------------------
    # Constructor
    # ----------------------------
    def __init__(self, spark):
        self.spark = spark

    # ----------------------------
    # Read
    # ----------------------------
    def read(self, table):
        df = (
            self.spark.read.format("org.apache.spark.sql.cassandra")
            .options(keyspace="datalake", table=table)
            .load()
        )
        return df

    # ---------------------------------------------------------------------
    # Ghi DataFrame vào bảng (overwrite), dùng cho lần ghi dữ liệu vào đầu tiên
    # ---------------------------------------------------------------------
    def insert(self, table, df):
        df = df.withColumn("company_id", lit(None))
        df = df.select(
            "create_time",
            "job_id",
            "campaign_id",
            "group_id",
            "publisher_id",
            "custom_track",
            "bid",
        )
        try:
            df.write.format("org.apache.spark.sql.cassandra").mode("overwrite").options(
                **{
                    "keyspace": "datalake",
                    "table": table,
                    "confirm.truncate": "true",  # Truncate & Load
                }
            ).save()
            return True

        except Exception as e:
            return False
