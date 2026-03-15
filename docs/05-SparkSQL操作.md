# 5. Spark SQL 操作

## 5.1 表创建

### 5.1.1 基础表

```sql
CREATE TABLE prod_db.users (
    user_id BIGINT COMMENT '用户ID',
    username STRING COMMENT '用户名',
    email STRING COMMENT '邮箱',
    age INT COMMENT '年龄',
    created_at TIMESTAMP COMMENT '创建时间'
) USING iceberg
PARTITIONED BY (days(created_at))
TBLPROPERTIES (
    'format-version' = '2',
    'write.distribution-mode' = 'hash'
);
```

### 5.1.2 复合分区

```sql
-- 年份 + 桶
CREATE TABLE prod_db.orders (
    order_id BIGINT,
    user_id BIGINT,
    amount DECIMAL(10, 2),
    order_date DATE
) USING iceberg
PARTITIONED BY (years(order_date), bucket(16, user_id));
```

---

## 5.2 数据写入

### 5.2.1 INSERT

```sql
-- 单条插入
INSERT INTO prod_db.users VALUES (1, 'alice', 'alice@email.com', 25, CURRENT_TIMESTAMP);

-- 批量插入
INSERT INTO prod_db.users VALUES 
    (2, 'bob', 'bob@email.com', 30, TIMESTAMP '2024-01-16 11:00:00'),
    (3, 'charlie', 'charlie@email.com', 28, TIMESTAMP '2024-01-17 12:00:00');

-- 从查询插入
INSERT INTO prod_db.users
SELECT * FROM staging_users;
```

### 5.2.2 MERGE INTO

```sql
MERGE INTO prod_db.users t
USING staging_updates s
ON t.user_id = s.user_id
WHEN MATCHED THEN UPDATE SET
    username = s.username,
    email = s.email
WHEN NOT MATCHED THEN INSERT *;
```

---

## 5.3 时间旅行

```sql
-- 查看历史
SELECT * FROM prod_db.users HISTORY;

-- 基于时间查询
SELECT * FROM prod_db.users TIMESTAMP AS OF '2024-01-15 10:00:00';

-- 基于快照ID
SELECT * FROM prod_db.users VERSION AS OF 12345678901234;

-- 回滚
ALTER TABLE prod_db.users SET SNAPSHOT TIMESTAMP '2024-01-14 00:00:00';
```

---

## 5.4 模式演进

```sql
-- 添加列
ALTER TABLE users ADD COLUMNS (phone STRING);

-- 删除列
ALTER TABLE users DROP COLUMN phone;

-- 重命名列
ALTER TABLE users RENAME COLUMN username TO user_name;

-- 更改类型
ALTER TABLE users ALTER COLUMN age TYPE BIGINT;
```

---

## 5.5 存储过程

```sql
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

-- 删除孤立文件
CALL iceberg_system.remove_orphan_files(
    table => 'prod_db.users',
    older_than => TIMESTAMP '2024-01-01 00:00:00'
);
```

---

## 5.6 元数据表

```sql
-- 当前数据文件
SELECT * FROM prod_db.users$files;

-- Manifest 清单
SELECT * FROM prod_db.users$manifests;

-- 快照历史
SELECT * FROM prod_db.users$snapshots;

-- 分区统计
SELECT * FROM prod_db.users$partitions;
```

---

## 下一步

- [code/sql/iceberg-spark.sql](../code/sql/iceberg-spark.sql) - 完整 SQL 脚本
- [06-JavaAPI操作](./06-JavaAPI操作.md) - 学习 Java API
