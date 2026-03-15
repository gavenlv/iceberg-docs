# 13. 系统集成 - OLAP 引擎

本章介绍 Iceberg 与各种 OLAP 引擎的集成。

---

## 13.1 Apache Doris

### 13.1.1 集成架构

```
┌─────────────────────────────────────────────────────────────────────┐
│                    Doris + Iceberg 架构                                │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│  ┌─────────────┐                                                  │
│  │   Doris    │                                                  │
│  │  FE/BE     │                                                  │
│  └──────┬──────┘                                                  │
│         │ Multi-Catalog                                            │
│         ▼                                                          │
│  ┌─────────────────────────────────────────────┐                  │
│  │              Iceberg Catalog                  │                  │
│  │                                             │                  │
│  │   - HMS (Hive Metastore)                   │                  │
│  │   - Glue (AWS Glue)                        │                  │
│  │   - JindoFS (阿里云 OSS)                   │                  │
│  └─────────────────────────────────────────────┘                  │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

### 13.1.2 创建 Catalog

```sql
-- 1. Hive Metastore Catalog
CREATE CATALOG iceberg_hms PROPERTIES (
    "type" = "iceberg",
    "iceberg.catalog.type" = "hms",
    "hive.metastore.uris" = "thrift://localhost:9083"
);

-- 2. AWS Glue Catalog
CREATE CATALOG iceberg_glue PROPERTIES (
    "type" = "iceberg",
    "iceberg.catalog.type" = "glue",
    "glue.endpoint" = "https://glue.us-east-1.amazonaws.com",
    "glue.region" = "us-east-1",
    "aws.credentials.provider" = "org.apache.doris.catalog.credentials.DefaultInstanceProfileCredentialsProvider"
);

-- 3. JindoFS (阿里云 OSS)
CREATE CATALOG iceberg_jindo PROPERTIES (
    "type" = "iceberg",
    "iceberg.catalog.type" = "hms",
    "hive.metastore.uris" = "thrift://localhost:9083",
    "oss.endpoint" = "oss-cn-hangzhou.aliyuncs.com",
    "fs.oss.impl" = "com.aliyun.jindodata.oss.JindoOssFileSystem"
);
```

### 13.1.3 查询操作

```sql
-- 切换 Catalog
USE iceberg_hms;

-- 查看数据库
SHOW DATABASES;

-- 查看表
SHOW TABLES;

-- 查询 Iceberg 表
SELECT * FROM iceberg_hms.db.table LIMIT 10;

-- 聚合查询
SELECT 
    DATE(created_at) as date,
    COUNT(*) as count
FROM iceberg_hms.prod_db.users
GROUP BY 1
ORDER BY 1 DESC;

-- 时间旅行查询
SELECT * FROM iceberg_hms.prod_db.users 
TIMESTAMP AS OF '2024-01-15 10:00:00';
```

### 13.1.4 写入操作

```sql
-- INSERT INTO
INSERT INTO iceberg_hms.prod_db.target_table
SELECT * FROM source_table;

-- INSERT OVERWRITE
INSERT OVERWRITE iceberg_hms.prod_db.target_table
SELECT * FROM staging_table;

-- 写入特定分区
INSERT INTO iceberg_hms.prod_db.orders PARTITION (order_date = '2024-01-15')
SELECT order_id, customer_id, amount FROM staging_orders;
```

---

## 13.2 ClickHouse

### 13.2.1 集成方式

ClickHouse 通过 S3 表引擎读取 Iceberg 数据：

```
┌─────────────────────────────────────────────────────────────────────┐
│                 ClickHouse + Iceberg (S3)                            │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│  ┌─────────────┐                                                  │
│  │ ClickHouse  │                                                  │
│  │   Server    │                                                  │
│  └──────┬──────┘                                                  │
│         │ S3 Table Engine                                          │
│         ▼                                                          │
│  ┌─────────────────────────────────────────────┐                  │
│  │              S3 / MinIO                      │                  │
│  │                                             │                  │
│  │   data/          metadata/                 │                  │
│  │   └── parquet       └── v1.json            │                  │
│  └─────────────────────────────────────────────┘                  │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

### 13.2.2 配置

```sql
-- 13.2.2.1 创建 S3 表（Iceberg 格式）
CREATE TABLE iceberg_table
ENGINE = S3(
    's3://bucket/warehouse/db/table/metadata/xxx.metadata.json',
    'JSONEachRow'
)
SETTINGS 
    format = 'Iceberg',
    aws_access_key_id = 'minioadmin',
    aws_secret_access_key = 'minioadmin';

-- 13.2.2.2 使用 Iceberg 表引擎（20.1+）
CREATE TABLE orders_iceberg
ENGINE = Iceberg(
    'https://s3.amazonaws.com/bucket/warehouse/db/orders',
    'aws_access_key_id',
    'aws_secret_access_key'
)
ORDER BY (order_id, order_date);
```

### 13.2.3 查询

```sql
-- 基本查询
SELECT * FROM iceberg_table LIMIT 100;

-- 聚合查询
SELECT 
    toDate(created_at) as date,
    count() as cnt
FROM iceberg_table
GROUP BY 1
ORDER BY 2 DESC;
```

---

## 13.3 StarRocks

### 13.3.1 创建 Catalog

```sql
-- Hive Metastore
CREATE EXTERNAL CATALOG iceberg_catalog
PROPERTIES (
    "type" = "iceberg",
    "iceberg.catalog.type" = "hms",
    "hive.metastore.uris" = "thrift://localhost:9083'
);

-- AWS Glue
CREATE EXTERNAL CATALOG iceberg_glue
PROPERTIES (
    "type" = "iceberg",
    "iceberg.catalog.type" = "glue",
    "glue.endpoint" = "https://glue.us-east-1.amazonaws.com",
    "glue.region" = "us-east-1"
);
```

### 13.3.2 查询

```sql
-- 使用 Catalog
USE CATALOG iceberg_catalog;

-- 查询
SELECT * FROM prod_db.users WHERE age > 25;

-- 时间旅行
SELECT * FROM prod_db.users TIMESTAMP AS OF '2024-01-15 10:00:00';
```

---

## 13.4 OLAP 引擎对比

| 引擎 | Catalog 支持 | 写入支持 | 特点 |
|------|--------------|----------|------|
| **Doris** | HMS/Glue/Jindo | ✅ | 分析能力强，架构简单 |
| **ClickHouse** | S3 直接读取 | ❌ | 列式存储，高压缩 |
| **StarRocks** | HMS/Glue | ✅ | MPP 数据库，高并发 |

---

## 下一步

- [14-系统集成-数据建模](./14-系统集成-数据建模.md) - 学习 DBT 集成
