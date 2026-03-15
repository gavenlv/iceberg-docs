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

### 13.2.3 ClickHouse 读取 GCS Parquet 文件

ClickHouse 支持通过 S3 表引擎读取 Iceberg 数据，GCS 支持 S3 兼容 API。

#### 方案一：使用 S3 表引擎（通过 S3 兼容接口连接 GCS）

```sql
-- 13.2.3.1 创建 GCS (通过 S3 兼容接口) 的 Iceberg 表
CREATE TABLE iceberg_gcs_table
ENGINE = S3(
    's3://your-bucket/path/to/table/metadata/*.json',
    'JSONEachRow'
)
SETTINGS 
    format = 'Iceberg',
    -- GCS 的 S3 兼容 endpoint
    endpoint = 'https://storage.googleapis.com',
    bucket = 'your-bucket',
    -- 使用 GCS 的 HMAC 密钥或服务账号密钥
    aws_access_key_id = 'GOOG1...',
    aws_secret_access_key = 'your-secret-key';
```

#### 方案二：使用 Iceberg 表引擎（ClickHouse 23.3+，推荐）

```sql
-- 13.2.3.2 原生 GCS 支持（推荐）
CREATE TABLE orders_iceberg_gcs
ENGINE = Iceberg(
    'gs://your-bucket/warehouse/db/orders',
    'your-access-key',
    'your-secret-key'
)
SETTINGS 
    format = 'Iceberg';
```

#### GCS 配置步骤

1. **获取 GCS 访问凭证**：
   - 创建服务账号，授予 Storage Object Reader 权限
   - 下载 JSON 密钥或创建 HMAC 密钥

2. **配置 ClickHouse**（推荐使用配置文件）：

```xml
<!-- /etc/clickhouse/config.d/storage.xml -->
<clickhouse>
    <storage_configuration>
        <disks>
            <gcs>
                <type>object_storage</type>
                <object_storage_type>google</object_storage_type>
                <service_account_key_file>/path/to/key.json</service_account_key_file>
            </gcs>
        </disks>
    </storage_configuration>
</clickhouse>
```

3. **创建 Iceberg 表**：

```sql
-- 使用 GCS 原生协议
CREATE TABLE my_iceberg_table
(
    id Int64,
    name String,
    created_at DateTime
)
ENGINE = Iceberg(
    'gs://my-bucket/iceberg/warehouse/db/table',
    'my-project'
)
ORDER BY (id);
```

#### 读取 GCS 中的 Parquet 文件完整示例

```sql
-- 1. 定义 GCS 连接参数
SETTINGS 
    format = 'Iceberg',
    aws_access_key_id = 'YOUR_GCS_ACCESS_KEY',
    aws_secret_access_key = 'YOUR_GCS_SECRET_KEY',
    endpoint = 'https://storage.googleapis.com';

-- 2. 创建表（指向 GCS 中的 Parquet 文件路径）
CREATE TABLE gcs_parquet_data
ENGINE = S3(
    's3://my-bucket/data/users/*.parquet',
    'Parquet'
)
SETTINGS 
    bucket = 'my-bucket',
    endpoint = 'https://storage.googleapis.com',
    aws_access_key_id = 'YOUR_GCS_ACCESS_KEY',
    aws_secret_access_key = 'YOUR_GCS_SECRET_KEY';

-- 3. 查询数据
SELECT * FROM gcs_parquet_data LIMIT 100;
```

### 13.2.4 查询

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
