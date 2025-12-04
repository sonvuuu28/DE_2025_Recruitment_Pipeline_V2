from confluent_kafka import Consumer
from cassandra.cluster import Cluster
import json


class Cassandra:

    # ----------------------------
    # Constructor
    # ----------------------------
    def __init__(self, db):
        # Connect cluster & keyspace
        cluster = Cluster(["cassandra"])
        self.session = cluster.connect(db)

    # ----------------------------
    # Initialize consumer
    # ----------------------------
    def initialize_consumer(self):
        consumer = Consumer(
            {
                "bootstrap.servers": "broker:29092",
                "group.id": "group_id_test",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": True,
            }
        )

        return consumer

    # ----------------------------
    # Insert data from Kakfka into Cassandra
    # ----------------------------
    def insert_user_tracking(self, msg):
        event = json.loads(msg.value().decode("utf-8"))

        # Remove create_time
        event.pop("create_time")

        # Insert vào Cassandra
        self.session.execute(
            """
            INSERT INTO user_tracking (
                create_time, job_id, campaign_id, group_id, publisher_id, company_id, custom_track, bid
            ) VALUES (now(), %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                event.get("job_id"),
                event.get("campaign_id"),
                event.get("group_id"),
                event.get("publisher_id"),
                event.get("company_id"),
                event.get("custom_track"),
                event.get("bid"),
            ),
        )

    # ----------------------------
    # Main functions
    # ----------------------------
    def run(self, topic):

        # Initialize consumer
        consumer = self.initialize_consumer()

        # Subscribe topic
        consumer.subscribe([topic])

        # Insert into Cassandra
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                print("Error:", msg.error())
                continue

            self.insert_user_tracking(msg)
            consumer.commit(msg)


if __name__ == "__main__":
    cass = Cassandra("datalake")
    cass.run("user-tracking")
