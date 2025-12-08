-- Tiêu đề
```html
<header style="
  background-color: #5dade2;
  color: white;
  text-align: center;
  padding: 1rem 0;
  font-size: 1.8rem;
  font-weight: bold;
  letter-spacing: 1px;
  box-shadow: 0 4px 6px rgba(0,0,0,0.1);
  border-radius: 8px;
">
  Thống Kê Hôm Nay
</header>
```

```sql
-- Số công ty
select count(distinct(company_id)) 
from user_tracking;


-- Số việc làm
select count(distinct(job_id)) 
from user_tracking;


-- Tổng chi của nhà tuyển dụng 
select concat(round(sum(spend_hour), 2), " $")
from user_tracking
where dates = Curdate();


-- Tổng chi cho chuyển đổi
select concat(round(sum(spend_hour), 2), " $")
from user_tracking
where conversion = 1 and dates = Curdate();


-- Tỷ lệ chuyển đổi
select concat(round(sum(conversion) / count(conversion), 2), " %")
from user_tracking
where dates = Curdate();


-- Tần suất hoạt động trong ngày
select hours, sum(clicks) as 'Tổng lượt click'
from user_tracking
where dates = Curdate()
group by hours 
ORDER BY hours;


-- Tỷ trọng công việc được quan tâm
select job_id, count(job_id)
from user_tracking
where dates = Curdate()
group by job_id;
```