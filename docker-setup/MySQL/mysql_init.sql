-- Tạo database nếu chưa tồn tại
CREATE DATABASE IF NOT EXISTS realtime_db;
CREATE DATABASE IF NOT EXISTS data_warehouse;

-- Dùng database
USE realtime_db;

-- Tạo table tracking_summary
CREATE TABLE IF NOT EXISTS user_tracking (
    id VARCHAR(200),
    dates DATE,
    hours INT,
    job_id VARCHAR(255),
    company_id VARCHAR(255),
    campaign_id VARCHAR(255),
    publisher_id VARCHAR(255),
    group_id VARCHAR(255),
    clicks INT,
    conversion INT,
    unqualified INT,
    qualified INT,
    bid_set DOUBLE,
    spend_hour DOUBLE,
    sources VARCHAR(50),
    updated_at DATETIME,
    PRIMARY KEY (id)
);
