CREATE KEYSPACE if not exists datalake
WITH replication = {
  'class': 'SimpleStrategy',
  'replication_factor': 1
};

USE datalake;

CREATE TABLE user_tracking (
    create_time timeuuid PRIMARY KEY,
    job_id text,
    campaign_id text,
    group_id text,
    publisher_id text,
    company_id text,
    custom_track text,
    bid double
);