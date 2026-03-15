# Apache Iceberg Spark SQL 脚本集
# 配套文档：docs/05-SparkSQL操作.md
# 可直接在 spark-sql 中执行

# ============================================================
# 启动命令
# ============================================================
# spark-sql \
#   --packages org.apache.iceberg:iceberg-spark3-runtime:1.4.2 \
#   --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
#   --conf spark.sql.catalog.iceberg=org.apache.iceberg.spark.SparkCatalog \
#   --conf spark.sql.catalog.iceberg.type=hive \
#   --conf spark.sql.catalog.iceberg.uri=thrift://localhost:9083

# ============================================================
# 第一部分：库和表管理
# ============================================================

-- 查看当前 Catalog
SHOW CATALOGS;

-- 创建数据库
CREATE DATABASE IF NOT EXISTS prod_db;
CREATE DATABASE IF NOT EXISTS staging_db;

-- 使用数据库
USE prod_db;

-- 查看当前数据库的表
SHOW TABLES;

-- ============================================================
# 第二部分：创建表
# ============================================================

-- 2.1 基础表（无分区）
CREATE TABLE IF NOT EXISTS prod_db.simple_users (
    user_id BIGINT COMMENT '用户ID',
    username STRING COMMENT '用户名',
    email STRING COMMENT '邮箱',
    created_at TIMESTAMP COMMENT '创建时间'
) USING iceberg;

-- 2.2 带分区表 - 按天分区
CREATE TABLE IF NOT EXISTS prod_db.users (
    user_id BIGINT COMMENT '用户ID',
    username STRING COMMENT '用户名',
    email STRING COMMENT '邮箱',
    age INT COMMENT '年龄',
    status STRING DEFAULT 'active' COMMENT '状态',
    created_at TIMESTAMP COMMENT '创建时间'
) USING iceberg
COMMENT '用户表 - 按天分区'
PARTITIONED BY (days(created_at))
TBLPROPERTIES (
    'format-version' = '2',
    'write.distribution-mode' = 'hash'
);

-- 2.3 按小时分区（大表）
CREATE TABLE IF NOT EXISTS prod_db.events (
    event_id BIGINT COMMENT '事件ID',
    event_type STRING COMMENT '事件类型',
    user_id BIGINT COMMENT '用户ID',
    payload STRING COMMENT '载荷',
    event_time TIMESTAMP COMMENT '事件时间'
) USING iceberg
PARTITIONED BY (hours(event_time));

-- 2.4 复合分区 - 年份 + 桶
CREATE TABLE IF NOT EXISTS prod_db.orders (
    order_id BIGINT,
    user_id BIGINT,
    amount DECIMAL(10, 2),
    order_date DATE
) USING iceberg
PARTITIONED BY (years(order_date), bucket(16, user_id));

-- ============================================================
# 第三部分：数据写入
# ============================================================

-- 3.1 单条插入
INSERT INTO prod_db.users VALUES 
    (1, 'alice', 'alice@example.com', 25, 'active', TIMESTAMP '2024-01-15 10:00:00');

-- 3.2 批量插入
INSERT INTO prod_db.users VALUES 
    (2, 'bob', 'bob@example.com', 30, 'active', TIMESTAMP '2024-01-16 11:00:00'),
    (3, 'charlie', 'charlie@example.com', 28, 'inactive', TIMESTAMP '2024-01-17 12:00:00'),
    (4, 'david', 'david@example.com', 35, 'active', TIMESTAMP '2024-01-18 13:00:00'),
    (5, 'eve', 'eve@example.com', 22, 'active', TIMESTAMP '2024-01-19 14:00:00');

-- 3.3 从查询插入
INSERT INTO prod_db.users
SELECT user_id + 1000, username, email, age, status, created_at
FROM prod_db.users WHERE user_id <= 3;

-- 3.4 覆盖写入
INSERT OVERWRITE prod_db.users
SELECT * FROM (
    SELECT 10 AS user_id, 'new_user1' AS username, 'new1@email.com' AS email,
           25 AS age, 'active' AS status, TIMESTAMP '2024-01-20 10:00:00' AS created_at
);

-- 3.5 MERGE INTO
MERGE INTO prod_db.users t
USING staging_db.user_updates s
ON t.user_id = s.user_id
WHEN MATCHED THEN UPDATE SET
    username = s.username,
    email = s.email
WHEN NOT MATCHED THEN INSERT *;

-- ============================================================
# 第四部分：数据查询
# ============================================================

SELECT * FROM prod_db.users;
SELECT * FROM prod_db.users WHERE status = 'active';
SELECT status, COUNT(*) as count, AVG(age) as avg_age FROM prod_db.users GROUP BY status;

-- ============================================================
# 第五部分：时间旅行
# ============================================================

-- 查看历史
SELECT * FROM prod_db.users HISTORY;

-- 基于时间戳查询
SELECT * FROM prod_db.users TIMESTAMP AS OF '2024-01-15 12:00:00';

-- 回滚
ALTER TABLE prod_db.users SET SNAPSHOT TIMESTAMP '2024-01-16 00:00:00';

-- ============================================================
# 第六部分：模式演进
# ============================================================

-- 添加列
ALTER TABLE prod_db.users ADD COLUMNS (phone STRING COMMENT '手机号');

-- 删除列
ALTER TABLE prod_db.users DROP COLUMN phone;

-- 重命名列
ALTER TABLE prod_db.users RENAME COLUMN username TO user_name;

-- 更改列类型
ALTER TABLE prod_db.users ALTER COLUMN age TYPE BIGINT;

-- ============================================================
# 第七部分：存储过程
# ============================================================

-- 快照过期
CALL iceberg_system.expire_snapshots(
    table => 'prod_db.users',
    older_than => TIMESTAMP '2024-01-01 00:00:00',
    retain_last => 10
);

-- 小文件合并
CALL iceberg_system.compact_table(
    table => 'prod_db.users',
    options => map(
        'min-file-size-bytes', '10485760',
        'max-file-size-bytes', '134217728'
    )
);

-- ============================================================
# 第八部分：元数据表
# ============================================================

SELECT * FROM prod_db.users$files;
SELECT * FROM prod_db.users$manifests;
SELECT * FROM prod_db.users$snapshots;
SELECT * FROM prod_db.users$partitions;

-- ============================================================
# 清理
# ============================================================
-- DROP TABLE IF EXISTS prod_db.users;
-- DROP DATABASE IF EXISTS prod_db CASCADE;
