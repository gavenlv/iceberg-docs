# Apache Iceberg Flink 示例
# 配套文档：docs/08-Flink操作.md

## 1. Maven 依赖

```xml
<dependency>
    <groupId>org.apache.iceberg</groupId>
    <artifactId>iceberg-flink-runtime</artifactId>
    <version>1.4.2</version>
</dependency>
<dependency>
    <groupId>org.apache.flink</groupId>
    <artifactId>flink-connector-kafka</artifactId>
    <version>1.17.1</version>
</dependency>
```

---

## 2. Flink SQL 示例

```sql
-- 2.1 创建 Catalog
CREATE CATALOG iceberg_catalog WITH (
    'type' = 'iceberg',
    'catalog-type' = 'hive',
    'hive-conf-dir' = '/etc/hive/conf'
);

USE CATALOG iceberg_catalog;

-- 2.2 创建数据库
CREATE DATABASE IF NOT EXISTS prod_db;

-- 2.3 创建表
CREATE TABLE prod_db.users (
    user_id BIGINT,
    username STRING,
    email STRING,
    age INT,
    created_at TIMESTAMP
) WITH (
    'format-version' = '2',
    'write.distribution-mode' = 'hash',
    'partitioning' = 'days(created_at)'
);

-- 2.4 插入数据
INSERT INTO prod_db.users VALUES 
    (1, 'alice', 'alice@email.com', 25, TIMESTAMP '2024-01-15 10:00:00'),
    (2, 'bob', 'bob@email.com', 30, TIMESTAMP '2024-01-16 11:00:00');

-- 2.5 查询
SELECT * FROM prod_db.users;

-- 2.6 聚合查询
SELECT 
    DATE(created_at) as date,
    COUNT(*) as count
FROM prod_db.users
GROUP BY DATE(created_at);
```

---

## 3. DataStream API - Iceberg Sink

```java
package com.example.iceberg.flink;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.iceberg.sink.IcebergSink;
import org.apache.flink.connector.iceberg.config.IcebergSinkOptions;
import org.apache.flink.streaming.api.datastream.DataStream;

public class FlinkIcebergSinkExample {
    
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // 启用 Checkpoint
        env.enableCheckpointing(30000);
        
        // Kafka Source
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
            .setBootstrapServers("localhost:9092")
            .setGroupId("iceberg-flink-consumer")
            .setTopics("user_events")
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setValueOnlyDeserializer(new SimpleStringSchema())
            .build();
        
        DataStream<String> kafkaData = env.fromSource(
            kafkaSource,
            WatermarkStrategy.noWatermarks(),
            "Kafka Source"
        );
        
        // 配置 Iceberg Sink
        IcebergSinkOptions options = new IcebergSinkOptions();
        options.setCatalogName("iceberg_catalog");
        options.setDatabaseName("prod_db");
        options.setTableName("users");
        options.setCheckpointInterval(30000);
        
        // 创建 Sink
        IcebergSink<String> sink = IcebergSink.builder()
            .forRowData(kafkaData)
            .with(options)
            .build();
        
        kafkaData.sink(sink);
        
        env.execute("Flink Iceberg Sink Job");
    }
}
```

---

## 4. DataStream API - Iceberg Source

```java
package com.example.iceberg.flink;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.connector.iceberg.source.IcebergSource;
import org.apache.flink.connector.iceberg.source.enumerator.IcebergSourceEnumeratorUtils;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.data.RowData;

public class FlinkIcebergSourceExample {
    
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // 构建 Iceberg Source
        IcebergSource<RowData> source = IcebergSource.forRowData()
            .withCatalogName("iceberg_catalog")
            .withDatabaseName("prod_db")
            .withTableName("users")
            .withScanSpecificOptions(
                IcebergSourceEnumeratorUtils.createScanContext(
                    134217728,  // split size
                    1,          // split open file cost
                    true        // include column stats
                )
            )
            .build();
        
        // 读取数据
        env.fromSource(
            source,
            WatermarkStrategy.noWatermarks(),
            "Iceberg Source"
        )
        .print();
        
        env.execute("Flink Iceberg Source Job");
    }
}
```

---

## 5. 完整数据管道：Kafka -> Flink -> Iceberg

```java
package com.example.iceberg.flink;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.iceberg.sink.IcebergSink;
import org.apache.flink.connector.iceberg.config.IcebergSinkOptions;
import org.apache.flink.streaming.api.datastream.DataStream;

public class KafkaToIcebergPipeline {
    
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // Checkpoint 配置
        env.enableCheckpointing(30000);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(1000);
        
        // ============ 步骤 1: 从 Kafka 读取数据 ============
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
            .setBootstrapServers("localhost:9092")
            .setGroupId("kafka-to-iceberg")
            .setTopics("user_events")
            .setStartingOffsets(OffsetsInitializer.latest())
            .setValueOnlyDeserializer(new SimpleStringSchema())
            .build();
        
        DataStream<String> rawData = env.fromSource(
            kafkaSource,
            WatermarkStrategy.noWatermarks(),
            "Kafka Source"
        );
        
        // ============ 步骤 2: 解析数据 ============
        // 实际项目中需要 JSON 解析
        
        // ============ 步骤 3: 写入 Iceberg ============
        IcebergSinkOptions options = new IcebergSinkOptions();
        options.setCatalogName("iceberg_catalog");
        options.setDatabaseName("prod_db");
        options.setTableName("users");
        options.setCheckpointInterval(30000);
        
        IcebergSink<String> icebergSink = IceinkSink.builder()
            .forRowData(rawData)
            .with(options)
            .build();
        
        rawData.sink(icebergSink);
        
        env.execute("Kafka to Iceberg Pipeline");
    }
}
```

---

## 6. 启动 Flink SQL Client

```bash
# 启动 Flink SQL Client
./bin/sql-client.sh \
    -j /path/to/iceberg-flink-runtime-1.4.2.jar \
    embedded
```

---

## 7. 最佳实践

```java
// Checkpoint 配置
env.enableCheckpointing(30000);
env.getCheckpointConfig().setMinPauseBetweenCheckpoints(1000);
env.getCheckpointConfig().setCheckpointTimeout(600000);
env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);

// 并行度配置
dataStream.sink(icebergSink).setParallelism(4);
```
