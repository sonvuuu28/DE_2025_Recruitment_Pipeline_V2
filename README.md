# **DE Project: Recruitment Pipeline**

[![Python](https://img.shields.io/badge/python-3.10-blue)](https://www.python.org/)
[![Spark](https://img.shields.io/badge/spark-3.5.6-orange)](https://spark.apache.org/)
[![Flink](https://img.shields.io/badge/Flink-latest-orange)](https://flink.apache.org/)
[![Kafka](https://img.shields.io/badge/Kafka-3%2B-black)](https://kafka.apache.org/)
[![Airflow](https://img.shields.io/badge/Airflow-latest-blue)](https://airflow.apache.org/)
[![Cassandra](https://img.shields.io/badge/Cassandra-latest-red)](https://cassandra.apache.org/)
[![MySQL](https://img.shields.io/badge/MySQL-latest-lightgrey)](https://www.mysql.com/)
[![Grafana](https://img.shields.io/badge/Grafana-latest-orange)](https://grafana.com/)
[![Docker](https://img.shields.io/badge/Docker-latest-blue)](https://www.docker.com/)
[![GitHub](https://img.shields.io/badge/GitHub-latest-black)](https://github.com/)

---

## Mục lục

1. [I. Tổng quan dự án](#i-tổng-quan-dự-án)
2. [II. Kết quả đạt được](#ii-kết-quả-đạt-được)

> 📄 **Note**: Vui lòng tham khảo file `REPORT.pdf` đi kèm để hiểu chi tiết về kiến trúc hệ thống, luồng xử lý dữ liệu, thiết kế ETL và cách triển khai code cho từng thành phần.

---

# I. Tổng quan dự án

## 1. Mục tiêu dự án

Hệ thống gồm **2 luồng ETL**, được **container hóa bằng Docker**, triển khai trên **máy ảo VirtualBox** và tích hợp **CI/CD qua GitHub**.

---

### Luồng 1 – Micro-Batch  
**Kafka → Cassandra → PySpark → MySQL → Grafana**  
*(Điều phối bởi Airflow)*

- Dữ liệu từ Kafka được lưu trữ dữ liệu thô vào Cassandra *(Data Lake)*
- Dữ liệu được transform bằng Spark + Python
- Kết quả được load vào MySQL *(Data Warehouse)*
- Airflow điều phối các job Spark/Python để transform và nạp dữ liệu
- Dữ liệu OLAP trong MySQL phục vụ báo cáo và phân tích theo lịch

---

### Luồng 2 – Real-time  
**Kafka → Flink → MySQL → Grafana**

- Dữ liệu từ Kafka được xử lý thời gian thực bằng Flink
- Kết quả được nạp vào MySQL
- Trực quan hóa real-time trên Grafana
- Đảm bảo độ trễ thấp và theo dõi liên tục

---

## 2. High Level Architecture

Hệ thống gồm một luồng dữ liệu được Airflow lập lịch, đi từ:

**Sources (Kafka) → Ingest → Data Lake (Cassandra) → ETL (Spark) → Data Warehouse (MySQL) → Consumers (Grafana / SQL)**

Bên cạnh đó, có một luồng real-time:

**Kafka → Flink → MySQL → Grafana**

Tất cả các thành phần đều được container hóa bằng Docker và chạy trong VM.

![High Level Architecture](images/hla.png)

---

## 3. Input / Output

### Input

- File CSV tracking
- API Python sinh sự kiện (giả lập CDC), tạo bản ghi chứa metadata tracking

| Column Name   | Description |
|--------------|-------------|
| create_time  | Thời điểm event được tạo (UUID v1) |
| job_id       | ID công việc liên quan đến event |
| custom_track | Loại event: click, conversion, qualified, unqualified |
| bid          | Giá thầu (bid) cho event |
| campaign_id  | ID chiến dịch quảng cáo |
| group_id     | ID nhóm |
| publisher_id | ID nhà xuất bản |

---

### Output

- Dashboard phân tích trên Grafana  
- Pipeline ETL micro-batch tự động  
- Toàn bộ hệ thống chạy trên single VM VirtualBox  

**Flat Table output**

| Column Name   | Description |
|--------------|-------------|
| id           | ID bản ghi tự sinh (unique) |
| job_id       | ID công việc liên quan đến event |
| dates        | Ngày xảy ra event (YYYY-MM-DD) |
| hours        | Giờ trong ngày khi event xảy ra (0–23) |
| company_id   | ID công ty sở hữu job/campaign |
| group_id     | ID nhóm liên quan |
| campaign_id  | ID chiến dịch |
| publisher_id | ID nhà xuất bản |
| click        | Số lần click |
| conversion   | Số lần chuyển đổi |
| qualified    | Số lượt qualified |
| unqualified  | Số lượt unqualified |
| bid_set      | Giá thầu trung bình |
| spend_hour   | Tổng chi tiêu theo giờ |
| sources      | Nguồn dữ liệu (ví dụ: Cassandra) |
| updated_at   | Thời điểm cập nhật bản ghi |

---

# II. Kết quả đạt được

## 1. Kafka

![Kafka](images/demo_kafka.png)

Kafka đã tự động tạo topic `user-tracking`.

---

## 2. Cassandra (Data Lake)

![Cassandra 1](images/demo_cass_1.png)
![Cassandra 2](images/demo_cass_2.png)

Data Lake trên Cassandra đã được tạo và hoạt động.

---

## 3. MySQL (Data Warehouse)

![MySQL](images/demo_mysql.png)

MySQL đã tạo 2 database và hoạt động:

- `data_warehouse`: phục vụ phân tích lâu dài  
- `realtime_db`: phục vụ dashboard thời gian thực  

---

## 4. Airflow

![Airflow](images/demo_airflow.png)

Airflow chịu trách nhiệm lập lịch và điều phối công việc, tự động kích hoạt luồng ETL sau mỗi 5 phút.

---

## 5. Grafana (Dashboard)

Dashboard hiển thị dữ liệu streaming theo thời gian thực, giúp theo dõi và giám sát các chỉ số liên tục.

![Grafana](images/demo_grafana.gif)