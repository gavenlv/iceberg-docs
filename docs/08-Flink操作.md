# 8. Flink 操作

## 8.1 Maven 依赖

```xml
<dependency>
    <groupId>org.apache.iceberg</groupId>
    <artifactId>iceberg-flink-runtime</artifactId>
    <version>1.4.2</version>
</dependency>
```

---

## 8.2 Flink SQL

### 8.2.1 创建 Catalog

```sql
CREATE CATALOG iceberg_catalog WITH (
    'type' = 'iceberg',
    'catalog-type' = 'hive',
    'hive-conf-dir' = '/etc/hive/conf'
);

USE CATALOG iceberg_catalog;
```

### 8.2.2 创建表

```sql
CREATE TABLE prod_db.users (
    user_id BIGINT,
    username STRING,
    email STRING,
    created_at TIMESTAMP
) WITH (
    'format-version' = '2',
    'partitioning' = 'days(created_at)'
);
```

### 8.2.3 插入数据

```sql
INSERT INTO prod_db.users VALUES 
    (1, 'alice', 'alice@email.com', TIMESTAMP '2024-01-15 10:00:00');
```

---

## 8.3 DataStream API

### 8.3.1 Iceberg Sink

```java
IcebergSinkOptions options = new IcebergSinkOptions();
options.setCatalogName("iceberg_catalog");
options.setDatabaseName("prod_db");
options.setTableName("users");

IcebergSink<RowData> sink = IcebergSink.builder()
    .forRowData(dataStream)
    .with(options)
    .build();

dataStream.sink(sink);
```

### 8.3.2 Iceberg Source

```java
IcebergSource<RowData> source = IcebergSource.forRowData()
    .withCatalogName("iceberg_catalog")
    .withDatabaseName("prod_db")
    .withTableName("users")
    .build();

env.fromSource(source, WatermarkStrategy.noWatermarks(), "Iceberg Source")
   .print();
```

---

## 8.4 Checkpoint 配置

```java
env.enableCheckpointing(30000);
env.getCheckpointConfig().setMinPauseBetweenCheckpoints(1000);
env.getCheckpointConfig().setCheckpointTimeout(600000);
```

---

## 下一步

- [code/flink/IcebergFlinkExamples.java](../code/flink/IcebergFlinkExamples.java) - 完整 Flink 代码
- [09-进阶主题](./09-进阶主题.md) - 深入学习进阶特性
