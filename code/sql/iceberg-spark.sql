# Apache Iceberg Spark SQL 脚本集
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
) USING iceberg
COMMENT '简单的用户表';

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
    'write.distribution-mode' = 'hash',
    'write.target-file-size-bytes' = '134217728'
);

-- 2.3 按小时分区（大表）
CREATE TABLE IF NOT EXISTS prod_db.events (
    event_id BIGINT COMMENT '事件ID',
    event_type STRING COMMENT '事件类型',
    user_id BIGINT COMMENT '用户ID',
    payload STRING COMMENT '载荷',
    event_time TIMESTAMP COMMENT '事件时间'
) USING iceberg
COMMENT '事件表 - 按小时分区'
PARTITIONED BY (hours(event_time))
TBLPROPERTIES (
    'format-version' = '2',
    'write.target-file-size-bytes' = '268435456'
);

-- 2.4 多重分区 - 年份 + 桶
CREATE TABLE IF NOT EXISTS prod_db.orders (
    order_id BIGINT COMMENT '订单ID',
    user_id BIGINT COMMENT '用户ID',
    amount DECIMAL(10, 2) COMMENT '金额',
    status STRING COMMENT '状态',
    order_date DATE COMMENT '订单日期',
    created_at TIMESTAMP COMMENT '创建时间'
) USING iceberg
COMMENT '订单表 - 复合分区'
PARTITIONED BY (years(order_date), bucket(16, user_id))
TBLPROPERTIES (
    'format-version' = '2'
);

-- 2.5 哈希分区（高基数）
CREATE TABLE IF NOT EXISTS prod_db.user_actions (
    action_id BIGINT COMMENT '行为ID',
    user_id BIGINT COMMENT '用户ID',
    action_type STRING COMMENT '行为类型',
    action_time TIMESTAMP COMMENT '行为时间'
) USING iceberg
COMMENT '用户行为表 - 哈希分区'
PARTITIONED BY (bucket(32, user_id))
TBLPROPERTIES (
    'format-version' = '2'
);

-- 2.6 V2 表（支持 Merge-on-Read）
CREATE TABLE IF NOT EXISTS prod_db.orders_v2 (
    order_id BIGINT,
    user_id BIGINT,
    amount DECIMAL(10, 2),
    status STRING,
    updated_at TIMESTAMP
) USING iceberg
PARTITIONED BY (days(updated_at))
TBLPROPERTIES (
    'format-version' = '2',
    'write.delete.mode' = 'merge-on-read',
    'write.update.mode' = 'merge-on-read',
    'write.merge.mode' = 'merge-on-read'
);

-- ============================================================
# 第三部分：数据写入
# ============================================================

-- 3.1 单条插入
INSERT INTO prod_db.users 
    (user_id, username, email, age, status, created_at)
VALUES 
    (1, 'alice', 'alice@example.com', 25, 'active', TIMESTAMP '2024-01-15 10:00:00');

-- 3.2 批量插入
INSERT INTO prod_db.users 
    (user_id, username, email, age, status, created_at)
VALUES 
    (2, 'bob', 'bob@example.com', 30, 'active', TIMESTAMP '2024-01-16 11:00:00'),
    (3, 'charlie', 'charlie@example.com', 28, 'inactive', TIMESTAMP '2024-01-17 12:00:00'),
    (4, 'david', 'david@example.com', 35, 'active', TIMESTAMP '2024-01-18 13:00:00'),
    (5, 'eve', 'eve@example.com', 22, 'active', TIMESTAMP '2024-01-19 14:00:00');

-- 3.3 从查询插入
INSERT INTO prod_db.users
SELECT 
    user_id + 1000,
    username,
    email,
    age,
    status,
    created_at
FROM prod_db.users
WHERE user_id <= 3;

-- 3.4 覆盖写入（Overwrite）
INSERT OVERWRITE prod_db.users
SELECT * FROM (
    SELECT 10 AS user_id, 'new_user1' AS username, 'new1@email.com' AS email,
           25 AS age, 'active' AS status, TIMESTAMP '2024-01-20 10:00:00' AS created_at
    UNION ALL
    SELECT 11 AS user_id, 'new_user2' AS username, 'new2@email.com' AS email,
           30 AS age, 'active' AS status, TIMESTAMP '2024-01-20 11:00:00' AS created_at
);

-- 3.5 分区覆盖（只覆盖特定分区）
INSERT OVERWRITE prod_db.users PARTITION (created_date = '2024-01-15')
SELECT user_id, username, email, age, status, created_at
FROM (
    SELECT 100 AS user_id, 'batch1' AS username, 'batch1@email.com' AS email,
           20 AS age, 'active' AS status, TIMESTAMP '2024-01-15 15:00:00' AS created_at
);

-- 3.6 MERGE INTO（更新/插入）
-- 首先创建 staging 表
CREATE TABLE IF NOT EXISTS staging_db.user_updates (
    user_id BIGINT,
    username STRING,
    email STRING,
    age INT,
    status STRING
) USING iceberg;

INSERT INTO staging_db.user_updates VALUES
    (1, 'alice_updated', 'alice.new@email.com', 26, 'active'),
    (6, 'new_user6', 'new6@email.com', 40, 'active');

-- 执行 MERGE
MERGE INTO prod_db.users t
USING staging_db.user_updates s
ON t.user_id = s.user_id
WHEN MATCHED THEN UPDATE SET
    username = s.username,
    email = s.email,
    age = s.age,
    status = s.status
WHEN NOT MATCHED THEN INSERT *;

-- ============================================================
# 第四部分：数据查询
# ============================================================

-- 4.1 基本查询
SELECT * FROM prod_db.users;

-- 4.2 过滤查询
SELECT * FROM prod_db.users WHERE status = 'active';

-- 4.3 聚合查询
SELECT status, COUNT(*) as count, AVG(age) as avg_age
FROM prod_db.users
GROUP BY status;

-- 4.4 分区裁剪
SELECT * FROM prod_db.users 
WHERE created_at >= TIMESTAMP '2024-01-15' 
  AND created_at < TIMESTAMP '2024-01-20';

-- 4.5 列裁剪
SELECT user_id, username FROM prod_db.users;

-- ============================================================
# 第五部分：时间旅行
# ============================================================

-- 5.1 查看表历史
SELECT * FROM prod_db.users HISTORY;

-- 5.2 基于时间戳查询
SELECT * FROM prod_db.users TIMESTAMP AS OF '2024-01-15 12:00:00';

-- 5.3 基于快照ID查询
-- 先获取快照ID
SELECT snapshot_id, committed_at FROM prod_db.users HISTORY;
-- 然后查询
-- SELECT * FROM prod_db.users VERSION AS OF <snapshot_id>;

-- 5.4 回滚到历史版本
ALTER TABLE prod_db.users SET SNAPSHOT TIMESTAMP '2024-01-16 00:00:00';

-- 5.5 回滚到特定快照
-- ALTER TABLE prod_db.users SET SNAPSHOT <snapshot_id>;

-- ============================================================
# 第六部分：模式演进
# ============================================================

-- 6.1 添加列
ALTER TABLE prod_db.users ADD COLUMNS (
    phone STRING COMMENT '手机号',
    address STRING COMMENT '地址'
);

-- 6.2 添加带默认值的列
ALTER TABLE prod_db.users ADD COLUMNS (
    country STRING DEFAULT 'China' COMMENT '国家'
);

-- 6.3 删除列
ALTER TABLE prod_db.users DROP COLUMN phone;
ALTER TABLE prod_db.users DROP COLUMNS (address, country);

-- 6.4 重命名列
ALTER TABLE prod_db.users RENAME COLUMN username TO user_name;

-- 6.5 更改列类型
ALTER TABLE prod_db.users ALTER COLUMN age TYPE BIGINT;

-- 6.6 更改列注释
ALTER TABLE prod_db.users ALTER COLUMN user_id COMMENT '用户唯一标识';

-- 6.7 更改列顺序
ALTER TABLE prod_db.users ALTER COLUMN email AFTER user_id;
ALTER TABLE prod_db.users ALTER COLUMN status FIRST;

-- 6.8 嵌套字段操作（V2）
-- ALTER TABLE prod_db.users ALTER COLUMN properties ADD FIELD city STRING;
-- ALTER TABLE prod_db.users ALTER COLUMN properties DROP FIELD city;

-- ============================================================
# 第七部分：分区演进
# ============================================================

-- 7.1 修改分区策略（天 -> 小时）
-- ALTER TABLE prod_db.events SET PARTITION SPEC (hours(event_time));

-- 7.2 修改桶数量
-- ALTER TABLE prod_db.users SET PARTITION SPEC (bucket(32, user_id));

-- 7.3 恢复分区策略
-- ALTER TABLE prod_db.users SET PARTITION SPEC (days(created_at));

-- ============================================================
# 第八部分：存储过程
# ============================================================

-- 8.1 快照过期
CALL iceberg_system.expire_snapshots(
    table => 'prod_db.users',
    older_than => TIMESTAMP '2024-01-01 00:00:00',
    retain_last => 10
);

-- 8.2 小文件合并
CALL iceberg_system.compact_table(
    table => 'prod_db.users',
    options => map(
        'min-file-size-bytes', '10485760',
        'max-file-size-bytes', '134217728',
        'min-output-file-size-bytes', '104857600'
    )
);

-- 8.3 删除孤立文件
CALL iceberg_system.remove_orphan_files(
    table => 'prod_db.users',
    older_than => TIMESTAMP '2024-01-01 00:00:00'
);

-- 8.4 Manifest 重写
CALL iceberg_system.rewrite_manifests(
    table => 'prod_db.users'
);

-- 8.5 回滚到快照
CALL iceberg_system.rollback_to_snapshot(
    table => 'prod_db.users',
    snapshot_id => 12345678901234
);

-- 8.6 Cherry-pick 快照
CALL iceberg_system.cherrypick_snapshot(
    table => 'prod_db.users',
    snapshot_id => 12345678901234
);

-- ============================================================
# 第九部分：元数据表查询
# ============================================================

-- 9.1 当前数据文件
SELECT * FROM prod_db.users$files;

-- 9.2 Manifest 清单
SELECT * FROM prod_db.users$manifests;

-- 9.3 快照历史
SELECT * FROM prod_db.users$snapshots;

-- 9.4 分区统计
SELECT * FROM prod_db.users$partitions;

-- 9.5 当前快照
SELECT * FROM prod_db.users$current_snapshot;

-- 9.6 Schema 信息
SELECT * FROM prod_db.users$schema;

-- 9.7 分区规范
SELECT * FROM prod_db.users$specs;

-- ============================================================
# 第十部分：表属性管理
# ============================================================

-- 10.1 查看表属性
SHOW TBLPROPERTIES prod_db.users;

-- 10.2 设置表属性
ALTER TABLE prod_db.users SET TBLPROPERTIES (
    'write.target-file-size-bytes' = '268435456',
    'write.metadata.delete-after-commit.enabled' = 'true',
    'write.metadata.previous-versions-max' = '100'
);

-- 10.3 移除表属性
ALTER TABLE prod_db.users UNSET TBLPROPERTIES ('write.metadata.previous-versions-max');

-- 10.4 查看表详细信息
DESCRIBE EXTENDED prod_db.users;

-- ============================================================
# 第十一部分：表维护
# ============================================================

-- 11.1 收集表统计信息
ANALYZE TABLE prod_db.users COMPUTE STATISTICS;

-- 11.2 查看表大小
SELECT 
    SUM(file_size_in_bytes) / 1024 / 1024 / 1024 as total_size_gb,
    COUNT(*) as file_count
FROM prod_db.users$files;

-- 11.3 查看分区分布
SELECT 
    partition,
    COUNT(*) as file_count,
    SUM(record_count) as total_records
FROM prod_db.users$files
GROUP BY partition
ORDER BY partition;

-- 11.4 查看小文件
SELECT 
    file_path,
    file_size_in_bytes / 1024 / 1024 as size_mb
FROM prod_db.users$files
WHERE file_size_in_bytes < 10485760
ORDER BY file_size_in_bytes;

-- ============================================================
# 第十二部分：高级查询
# ============================================================

-- 12.1 窗口函数
SELECT 
    user_id,
    username,
    created_at,
    LAG(created_at, 1) OVER (PARTITION BY status ORDER BY created_at) as prev_created,
    LEAD(created_at, 1) OVER (PARTITION BY status ORDER BY created_at) as next_created
FROM prod_db.users;

-- 12.2 CTE
WITH active_users AS (
    SELECT * FROM prod_db.users WHERE status = 'active'
)
SELECT 
    status,
    COUNT(*) as count,
    AVG(age) as avg_age
FROM active_users
GROUP BY status;

-- 12.3 子查询
SELECT * FROM prod_db.users 
WHERE user_id IN (
    SELECT user_id FROM prod_db.users 
    GROUP BY user_id 
    HAVING COUNT(*) > 1
);

-- 12.4 Join 查询
SELECT 
    u.*,
    o.order_id,
    o.amount
FROM prod_db.users u
LEFT JOIN prod_db.orders o ON u.user_id = o.user_id;

-- ============================================================
# 第十三部分：清理
# ============================================================

-- 删除测试数据（谨慎使用）
-- DROP TABLE IF EXISTS prod_db.users;
-- DROP TABLE IF EXISTS prod_db.events;
-- DROP TABLE IF EXISTS prod_db.orders;
-- DROP DATABASE IF EXISTS prod_db CASCADE;
-- DROP DATABASE IF EXISTS staging_db CASCADE;
