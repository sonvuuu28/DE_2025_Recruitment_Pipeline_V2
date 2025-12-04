from confluent_kafka import Producer
import json
import random
import time
from datetime import datetime, timezone, timedelta

# ============================
# Vietnam Recruitment Fake Data
# ============================

company_id = [
    "comp_fpt_software",
    "comp_viettel_group",
    "comp_tiki",
    "comp_vinfast",
    "comp_vpbank",
    "comp_mb_bank",
    "comp_vietcombank",
]

job_id = [
    "job_backend_engineer",
    "job_frontend_engineer",
    "job_fullstack_engineer",
    "job_data_engineer",
    "job_data_analyst",
    "job_machine_learning_engineer",
    "job_devops_engineer",
    "job_cloud_architect",
    "job_business_analyst",
]

campaign_id = [
    "camp_q4_mass_hiring",
    "camp_2025_tech_growth",
    "camp_vietnam_expansion",
    "camp_internship_2025",
    "camp_fresher_program",
    "camp_senior_engineer_hiring",
]

group_id = [
    "grp_technology",
    "grp_operations",
    "grp_finance",
    "grp_hr",
]

publisher_id = [
    "pub_vietnamworks",
    "pub_topcv",
    "pub_itviec",
    "pub_linkedin",
]


class Kafka:
    # ============================
    # Constructor & config Kafka producer
    # ============================
    def __init__(self, topic):
        conf = {"bootstrap.servers": "broker:29092"}
        self.producer = Producer(**conf)
        self.topic = topic

    # ============================
    # generate data
    # ============================
    def generate_event(self):
        return {
            # UTC +7
            "create_time": datetime.now(timezone(timedelta(hours=7))).strftime(
                "%Y-%m-%d %H:%M:%S.%f"
            )[:-3],
            "job_id": random.choice(job_id),
            "campaign_id": random.choice(campaign_id),
            "group_id": random.choice(group_id),
            "publisher_id": random.choice(publisher_id),
            "company_id": random.choice(company_id),
            "custom_track": random.choice(
                ["click", "conversion", "qualified", "unqualified"]
            ),
            "bid": round(random.uniform(1.0, 100.0), 2),
        }

    # ============================
    # Send data to Kafka continuously
    # ============================
    def send_events(self):
        try:
            while True:
                event = self.generate_event()
                self.producer.produce(self.topic, json.dumps(event))
                time.sleep(0.5)
        except KeyboardInterrupt:
            print("Stopped by user")
        finally:
            self.producer.flush()


if __name__ == "__main__":
    topic = "user-tracking"
    Kafka(topic).send_events()
