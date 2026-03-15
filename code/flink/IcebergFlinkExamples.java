# Apache Iceberg Flink 示例

## 1. Maven 依赖 (pom.xml)

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 
         http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <groupId>com.example</groupId>
    <artifactId>iceberg-flink-examples</artifactId>
    <version>1.0-SNAPSHOT</version>

    <properties>
        <java.version>11</java.version>
        <flink.version>1.17.1</flink.version>
        <scala.binary.version>2.12</scala.binary.version>
        <maven.compiler.source>11</maven.compiler.source>
        <maven.compiler.target>11</maven.compiler.target>
    </properties>

    <dependencies>
        <!-- Flink Core -->
        <dependency>
            <groupId>org.apache.flink</groupId>
            <artifactId>flink-streaming-java</artifactId>
            <version>${flink.version}</version>
            <scope>provided</scope>
        </dependency>
        
        <!-- Flink Table API -->
        <dependency>
            <groupId>org.apache.flink</groupId>
            <artifactId>flink-table-api-java-bridge</artifactId>
            <version>${flink.version}</version>
            <scope>provided</scope>
        </dependency>
        
        <dependency>
            <groupId>org.apache.flink</groupId>
            <artifactId>flink-table-planner-loader</artifactId>
            <version>${flink.version}</version>
            <scope>provided</scope>
        </dependency>
        
        <!-- Iceberg Flink Connector -->
        <dependency>
            <groupId>org.apache.iceberg</groupId>
            <artifactId>iceberg-flink-runtime</artifactId>
            <version>1.4.2</version>
        </dependency>
        
        <!-- Kafka Connector -->
        <dependency>
            <groupId>org.apache.flink</groupId>
            <artifactId>flink-connector-kafka</artifactId>
            <version>${flink.version}</version>
        </dependency>
        
        <!-- JSON -->
        <dependency>
            <groupId>com.fasterxml.jackson.core</groupId>
            <artifactId>jackson-databind</artifactId>
            <version>2.15.2</version>
        </dependency>
    </dependencies>
</project>
```

---

## 2. Flink SQL 示例

```sql
-- ============================================================
-- Flink Iceberg SQL 示例
-- ============================================================

-- 2.1 创建 Catalog
CREATE CATALOG iceberg_catalog WITH (
    'type' = 'iceberg',
    'catalog-type' = 'hive',
    'hive-conf-dir' = '/etc/hive/conf'
);

-- 2.2 使用 Catalog
USE CATALOG iceberg_catalog;

-- 2.3 创建数据库
CREATE DATABASE IF NOT EXISTS prod_db;

-- 2.4 创建 Iceberg 表
CREATE TABLE IF NOT EXISTS prod_db.users (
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

-- 2.5 插入数据
INSERT INTO prod_db.users VALUES 
    (1, 'alice', 'alice@email.com', 25, TIMESTAMP '2024-01-15 10:00:00'),
    (2, 'bob', 'bob@email.com', 30, TIMESTAMP '2024-01-16 11:00:00');

-- 2.6 批量插入
INSERT INTO prod_db.users
SELECT * FROM source_table;

-- 2.7 查询数据
SELECT * FROM prod_db.users;

-- 2.8 聚合查询
SELECT 
    DATE(created_at) as date,
    COUNT(*) as count
FROM prod_db.users
GROUP BY DATE(created_at);

-- 2.9 时间旅行
SELECT * FROM prod_db.users /*+ OPTIONS('scan-snapshot-id' = '12345678901234') */;

-- 2.10 追加文件（Incremental Append）
-- Iceberg 支持增量消费
SELECT * FROM prod_db.users /*+ OPTIONS('start-snapshot-id' = '12345678901234') */;
```

---

## 3. Flink DataStream API 示例

### 3.1 Iceberg Sink 示例

```java
package com.example.iceberg.flink;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.iceberg.sink.IcebergSink;
import org.apache.flink.connector.iceberg.config.IcebergSinkOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.formats.json.JsonRowDataDeserializeSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.data.RowData;

/**
 * Flink Iceberg Sink 示例
 */
public class FlinkIcebergSinkExample {
    
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // 启用 Checkpoint
        env.enableCheckpointing(10000);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(500);
        
        // 配置 Iceberg Sink
        IcebergSinkOptions options = new IcebergSinkOptions();
        options.setCatalogName("iceberg_catalog");
        options.setDatabaseName("prod_db");
        options.setTableName("users");
        options.setCheckpointInterval(10000);
        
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
        
        // 转换为 RowData（实际需要根据数据格式）
        // 这里简化处理，直接写入字符串
        DataStream<RowData> rowDataStream = kafkaData.map(new StringToRowDataMapper());
        
        // 创建 Iceberg Sink
        IcebergSink<RowData> sink = IcebergSink.builder()
            .forRowData(rowDataStream)
            .with(options)
            .build();
        
        // 添加 Sink
        rowDataStream.sink(sink);
        
        env.execute("Flink Iceberg Sink Job");
    }
}
```

### 3.2 Iceberg Source 示例

```java
package com.example.iceberg.flink;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.connector.iceberg.source.IcebergSource;
import org.apache.flink.connector.iceberg.source.enumerator.IcebergSourceEnumeratorUtils;
import org.apache.flink.connector.iceberg.source.reader.IcebergReaderFactoryUtils;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.data.RowData;

/**
 * Flink Iceberg Source 示例
 */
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
                    1000,  // split size
                    1,     // split open file cost
                    true   // include column stats
                )
            )
            .withReaderFactory(
                IcebergReaderFactoryUtils.createRowDataReaderFactory(
                    TypeInformation.of(RowData.class)
                )
            )
            .build();
        
        // 从 Iceberg 表读取数据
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

### 3.3 完整的数据管道示例

```java
package com.example.iceberg.flink;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.iceberg.sink.IcebergSink;
import org.apache.flink.connector.iceberg.config.IcebergSinkOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.*;
import org.apache.flink.api.common.typeinfo.TypeInformation;

/**
 * 完整的数据管道：Kafka -> Flink -> Iceberg
 */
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
        
        // ============ 步骤 2: 解析和转换数据 ============
        DataStream<RowData> parsedData = rawData
            .process(new ProcessFunction<String, RowData>() {
                
                private final RowType rowType = RowType.of(
                    new LogicalType[]{ 
                        new BigIntType(),
                        new VarCharType(),
                        new VarCharType(),
                        new IntType(),
                        new TimestampType()
                    },
                    new String[]{ "user_id", "username", "email", "age", "created_at" }
                );
                
                @Override
                public void process(String value, Context ctx, Collector<RowData> out) {
                    try {
                        // 解析 JSON（实际使用 JSON 解析库）
                        // 这里简化处理
                        String[] fields = value.split(",");
                        
                        GenericRowData row = new GenericRowData(5);
                        row.setField(0, Long.parseLong(fields[0]));  // user_id
                        row.setField(1, fields[1].getBytes());       // username
                        row.setField(2, fields[2].getBytes());       // email
                        row.setField(3, Integer.parseInt(fields[3])); // age
                        row.setField(4, System.currentTimeMillis() * 1000); // created_at
                        
                        out.collect(row);
                    } catch (Exception e) {
                        // 跳过解析错误的记录
                    }
                }
            })
            .returns(TypeInformation.of(RowData.class));
        
        // ============ 步骤 3: 写入 Iceberg ============
        IcebergSinkOptions options = new IcebergSinkOptions();
        options.setCatalogName("iceberg_catalog");
        options.setDatabaseName("prod_db");
        options.setTableName("users");
        options.setCheckpointInterval(30000);
        
        IcebergSink<RowData> icebergSink = IcebergSink.builder()
            .forRowData(parsedData)
            .with(options)
            .build();
        
        parsedData.sink(icebergSink);
        
        env.execute("Kafka to Iceberg Pipeline");
    }
}
```

---

## 4. 环境配置

### 4.1 flink-conf.yaml

```yaml
# Flink 配置
taskmanager.numberOfTaskSlots: 2
parallelism.default: 1

# Iceberg 配置
iceberg.engine: flink-1.17
iceberg.table.default.scan.start-snapshot-id: 
iceberg.table.default.split-size: 134217728
iceberg.table.default.planner: 
iceberg.table.default.isolation-level: serializable
```

### 4.2 启动 Flink SQL Client

```bash
# 下载 Iceberg flink-runtime jar
# 启动 Flink SQL Client
./bin/sql-client.sh \
    -j /path/to/iceberg-flink-runtime-1.4.2.jar \
    embedded \
    -s

# 或者使用 Kubernetes Session
flink-session.sh -d
```

---

## 5. 最佳实践

### 5.1 Checkpoint 配置

```java
// 启用 Checkpoint
env.enableCheckpointing(30000);  // 每 30 秒
env.getCheckpointConfig().setMinPauseBetweenCheckpoints(1000);
env.getCheckpointConfig().setCheckpointTimeout(600000);
env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);

// Exactly-Once 语义
env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
```

### 5.2 并行度配置

```java
// 设置 Source 并行度
DataStream<String> source = env.addSource(kafkaSource)
    .setParallelism(4);

// 设置 Sink 并行度
DataStream<RowData> sink = dataStream
    .sink(icebergSink)
    .setParallelism(4);
```

### 5.3 性能优化

```java
// Iceberg Sink 配置
IcebergSinkOptions options = new IcebergSinkOptions();
options.setWriterParallelism(4);           // 写入并行度
options.setFanoutWrite parallelism(4);     // 文件合并并行度
options.setCommitCheckpointInterval(10000); // 提交间隔

// 小文件合并
// 定期执行合并任务
CALL iceberg_system.compact_table(
    table => 'prod_db.users',
    options => map(
        'min-file-size-bytes', '10485760',
        'max-file-size-bytes', '134217728'
    )
);
```
