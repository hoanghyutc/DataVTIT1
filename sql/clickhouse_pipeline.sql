-- ==============================================================================
-- CLICKHOUSE SQL SCRIPT: DATA PIPELINE CÓ MÃ HÓA DỮ LIỆU
-- Lưu ý: load_clickhouse.py và decrypt_clickhouse.py đã tự động thực thi các
-- bước DDL/DML bên dưới. File này dùng để tham khảo, kiểm tra hoặc tạo Chart
-- trực tiếp trong ClickHouse / Apache Superset SQL Lab.
-- ==============================================================================

-- 1. Khởi tạo Database
CREATE DATABASE IF NOT EXISTS Customer;

-- 2. Khởi tạo bảng lưu trữ dữ liệu thô đã mã hóa (nhập từ MinIO Parquet)
CREATE TABLE IF NOT EXISTS Customer.customer_data (
    order_id String,
    order_status String,
    order_date_time DateTime,
    customer_id String,
    customer_phone String,
    customer_gender String,
    customer_age String,        -- Mã hóa AES-256-GCM (Base64)
    postal_code String,         -- Mã hóa AES-256-GCM (Base64)
    device_agent String,
    product_id String,
    product_name String,
    product_category String,
    quantity Int32,
    is_discount_applied UInt8,
    reward_points String,       -- Mã hóa AES-256-GCM (Base64)
    shipping_fee Float64,
    total_line_amount Float64,
    payment_method String,
    shipping_carrier String,
    delivery_date_time DateTime,
    stored_at DateTime('Asia/Ho_Chi_Minh')
) ENGINE = MergeTree()
ORDER BY (stored_at, order_id, product_id);

-- 3. Nạp dữ liệu Parquet từ MinIO vào ClickHouse qua hàm s3()
INSERT INTO Customer.customer_data
SELECT
    toString(order_id) AS order_id,
    order_status,
    parseDateTimeBestEffort(order_date_time) AS order_date_time,
    toString(customer_id) AS customer_id,
    customer_phone,
    customer_gender,
    customer_age,
    postal_code,
    device_agent,
    product_id,
    product_name,
    product_category,
    toInt32(quantity) AS quantity,
    toUInt8(is_discount_applied) AS is_discount_applied,
    reward_points,
    toFloat64(shipping_fee) AS shipping_fee,
    toFloat64(total_line_amount) AS total_line_amount,
    payment_method,
    shipping_carrier,
    parseDateTimeBestEffort(delivery_date_time) AS delivery_date_time,
    now('Asia/Ho_Chi_Minh') AS stored_at
FROM s3(
    'http://minio:9000/data-pipeline/datasets/NewData/data.parquet',
    'admin',
    'minio123',
    'Parquet'
);

-- 4. Kiểm tra dữ liệu đã mã hóa trong bảng nguồn (chứng minh các cột int đang là chuỗi Base64)
SELECT
    order_id,
    customer_age,
    postal_code,
    reward_points,
    stored_at
FROM Customer.customer_data
LIMIT 10;

-- ==============================================================================
-- 5. CÁC CÂU TRUY VẤN PHỤC VỤ APACHE SUPERSET DASHBOARD
--    (Sử dụng bảng Customer.customer_data_giai đã giải mã các trường int)
-- ==============================================================================

-- 5.1. Tổng quan KPI (Total Orders, Avg Age, Total Reward Points, Total Revenue)
SELECT
    uniqExact(order_id) AS total_orders,
    round(avg(customer_age), 1) AS avg_customer_age,
    sum(reward_points) AS total_reward_points,
    sum(total_line_amount) AS total_revenue
FROM Customer.customer_data_giai FINAL;

-- 5.2. Phân bố khách hàng & điểm thưởng theo nhóm tuổi (từ cột customer_age đã giải mã)
SELECT
    multiIf(
        customer_age < 25, '15 - 24',
        customer_age < 35, '25 - 34',
        customer_age < 45, '35 - 44',
        customer_age < 60, '45 - 59',
        '60+'
    ) AS age_group,
    count() AS total_items,
    round(avg(reward_points), 1) AS avg_reward_points,
    sum(total_line_amount) AS revenue
FROM Customer.customer_data_giai FINAL
WHERE customer_age IS NOT NULL
GROUP BY age_group
ORDER BY age_group;

-- 5.3. Top 10 mã bưu chính có tổng điểm thưởng cao nhất (từ postal_code & reward_points)
SELECT
    toString(postal_code) AS postal_code,
    uniqExact(order_id) AS order_count,
    sum(reward_points) AS total_reward_points,
    sum(total_line_amount) AS total_revenue
FROM Customer.customer_data_giai FINAL
WHERE postal_code IS NOT NULL
GROUP BY postal_code
ORDER BY total_reward_points DESC
LIMIT 10;

-- 5.4. Điểm thưởng trung bình & doanh thu theo danh mục sản phẩm và phương thức thanh toán
SELECT
    product_category,
    payment_method,
    round(avg(reward_points), 2) AS avg_reward_points,
    sum(total_line_amount) AS total_revenue
FROM Customer.customer_data_giai FINAL
GROUP BY product_category, payment_method
ORDER BY total_revenue DESC;
