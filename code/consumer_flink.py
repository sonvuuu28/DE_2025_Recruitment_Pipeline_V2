from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment


class Flink:
    # ============================
    # Constructor & config Flink environment
    # ============================
    def __init__(self):
        self.env = StreamExecutionEnvironment.get_execution_environment()
        self.t_env = StreamTableEnvironment.create(self.env)

    # ============================
    # Create "user-tracking" source table from Kafka
    # ============================
    def create_kafka_table(self):
        self.t_env.execute_sql(
            """
            CREATE TABLE user_tracking (
                create_time STRING,
                job_id STRING,
                campaign_id STRING,
                group_id STRING,
                company_id STRING,
                publisher_id STRING,
                custom_track STRING,
                bid DOUBLE
            ) WITH (
                'connector' = 'kafka',
                'topic' = 'user-tracking',
                'properties.bootstrap.servers' = 'broker:29092',
                'properties.group.id' = 'flink-group',
                'scan.startup.mode' = 'earliest-offset',
                'format' = 'json'
            )
            """
        )

    # ============================
    # Create MySQL sink table
    # ============================
    def create_mysql_table(self):
        self.t_env.execute_sql(
            """
            CREATE TABLE mysql_sink (
                id STRING,
                dates DATE,
                hours INT,
                job_id STRING,
                company_id STRING,
                campaign_id STRING,
                publisher_id STRING,
                group_id STRING,
                clicks INT,
                conversion INT,
                unqualified INT,
                qualified INT,
                bid_set DOUBLE,
                spend_hour DOUBLE,
                sources STRING,
                updated_at TIMESTAMP,
                PRIMARY KEY (dates, hours, job_id) NOT ENFORCED
            ) WITH (
                'connector' = 'jdbc',
                'url' = 'jdbc:mysql://de_project_v2-mysql-1:3306/realtime_db',
                'table-name' = 'user_tracking',
                'username' = 'root',
                'password' = '123',
                'sink.buffer-flush.max-rows' = '1',
                'sink.buffer-flush.interval' = '1s'
            )
            """
        )

    # ============================
    # insert transformed data into MySQL sink table
    # ============================
    def insert_mysql_sink(self):
        # 1. Query to transform and aggregate data
        table = self.t_env.sql_query(
            """
            SELECT
                UUID() AS id,
                CAST(create_time AS DATE) AS dates,
                CAST(EXTRACT(HOUR FROM CAST(create_time AS TIMESTAMP)) AS INT) AS hours,
                job_id,
                company_id,
                campaign_id,
                publisher_id,
                group_id,
                SUM(CASE WHEN custom_track='click' THEN 1 ELSE 0 END) AS clicks,
                SUM(CASE WHEN custom_track='conversion' THEN 1 ELSE 0 END) AS conversion,
                SUM(CASE WHEN custom_track='unqualified' THEN 1 ELSE 0 END) AS unqualified,
                SUM(CASE WHEN custom_track='qualified' THEN 1 ELSE 0 END) AS qualified,
                ROUND(AVG(bid),2) AS bid_set,
                ROUND(SUM(bid),2) AS spend_hour,
                CAST('Kafka' AS STRING) AS sources,
                CAST(CURRENT_TIMESTAMP + INTERVAL '7' HOUR AS TIMESTAMP(3)) AS updated_at
            FROM user_tracking
            GROUP BY CAST(create_time AS DATE),
                    CAST(EXTRACT(HOUR FROM CAST(create_time AS TIMESTAMP)) AS INT),
                    job_id,
                    company_id,
                    campaign_id,
                    publisher_id,
                    group_id
            """
        )

        # 2. Insert into MySQL sink table
        result = table.execute_insert("mysql_sink")

        # 3. Wait for the job to finish
        result.wait()

    def main(self):
        self.create_kafka_table()
        self.create_mysql_table()
        self.insert_mysql_sink()


if __name__ == "__main__":
    Flink().main()
