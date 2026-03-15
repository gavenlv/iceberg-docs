# Apache Iceberg Java API 示例

## 1. Maven 依赖 (pom.xml)

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 
         http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <groupId>com.example</groupId>
    <artifactId>iceberg-java-examples</artifactId>
    <version>1.0-SNAPSHOT</version>

    <properties>
        <java.version>11</java.version>
        <maven.compiler.source>11</maven.compiler.source>
        <maven.compiler.target>11</maven.compiler.target>
        <iceberg.version>1.4.2</iceberg.version>
    </properties>

    <dependencies>
        <!-- Iceberg Core -->
        <dependency>
            <groupId>org.apache.iceberg</groupId>
            <artifactId>iceberg-core</artifactId>
            <version>${iceberg.version}</version>
        </dependency>
        
        <!-- Iceberg API -->
        <dependency>
            <groupId>org.apache.iceberg</groupId>
            <artifactId>iceberg-api</artifactId>
            <version>${iceberg.version}</version>
        </dependency>
        
        <!-- Hive Catalog -->
        <dependency>
            <groupId>org.apache.iceberg</groupId>
            <artifactId>iceberg-hive-catalog</artifactId>
            <version>${iceberg.version}</version>
        </dependency>
        
        <!-- Parquet Writer -->
        <dependency>
            <groupId>org.apache.iceberg</groupId>
            <artifactId>iceberg-parquet</artifactId>
            <version>${iceberg.version}</version>
        </dependency>
        
        <!-- Hadoop Client -->
        <dependency>
            <groupId>org.apache.hadoop</groupId>
            <artifactId>hadoop-client</artifactId>
            <version>3.3.4</version>
        </dependency>
        
        <!-- Hive Metastore -->
        <dependency>
            <groupId>org.apache.hive</groupId>
            <artifactId>hive-metastore</artifactId>
            <version>3.1.2</version>
        </dependency>
        
        <!-- Testing -->
        <dependency>
            <groupId>junit</groupId>
            <artifactId>junit</artifactId>
            <version>4.13.2</version>
            <scope>test</scope>
        </dependency>
    </dependencies>
</project>
```

---

## 2. 基本表操作 (IcebergBasicOps.java)

```java
package com.example.iceberg;

import org.apache.iceberg.*;
import org.apache.iceberg.catalog.*;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.hadoop.conf.Configuration;
import java.util.*;

/**
 * Iceberg 基础表操作示例
 */
public class IcebergBasicOps {
    
    private final Catalog catalog;
    private final String database = "prod_db";
    private final String tableName = "users";
    
    public IcebergBasicOps() {
        // 初始化 Hive Catalog
        Map<String, String> props = new HashMap<>();
        props.put("type", "hive");
        props.put("uri", "thrift://localhost:9083");
        
        this.catalog = new HiveCatalog(new Configuration(), props);
    }
    
    public static void main(String[] args) {
        IcebergBasicOps ops = new IcebergBasicOps();
        ops.run();
    }
    
    public void run() {
        try {
            // 1. 创建命名空间
            createNamespace();
            
            // 2. 创建表
            Table table = createTable();
            
            // 3. 插入数据
            appendData(table);
            
            // 4. 查询数据
            readData(table);
            
            // 5. 时间旅行
            timeTravel(table);
            
            // 6. 查看历史
            showHistory(table);
            
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
    
    /**
     * 创建命名空间（数据库）
     */
    public void createNamespace() {
        Namespace ns = Namespace.of(database);
        try {
            catalog.createNamespace(ns);
            System.out.println("创建命名空间: " + database);
        } catch (AlreadyExistsException e) {
            System.out.println("命名空间已存在: " + database);
        }
    }
    
    /**
     * 创建 Iceberg 表
     */
    public Table createTable() {
        TableIdentifier tableId = TableIdentifier.of(database, tableName);
        
        // 定义表结构
        Schema schema = new Schema(
            Types.NestedField.required(1, "user_id", Types.LongType.get(), "用户ID"),
            Types.NestedField.required(2, "username", Types.StringType.get(), "用户名"),
            Types.NestedField.optional(3, "email", Types.StringType.get(), "邮箱"),
            Types.NestedField.required(4, "age", Types.IntegerType.get(), "年龄"),
            Types.NestedField.required(5, "created_at", Types.TimestampType.withZone(), "创建时间"),
            Types.NestedField.optional(6, "status", Types.StringType.get(), "状态")
        );
        
        // 定义分区策略
        PartitionSpec spec = PartitionSpec.builderFor(schema)
            .day("created_at")
            .build();
        
        // 表属性
        Map<String, String> properties = new HashMap<>();
        properties.put("format-version", "2");
        properties.put("write.distribution-mode", "hash");
        properties.put("write.target-file-size-bytes", "134217728");
        
        try {
            Table table = catalog.buildTable(tableId, schema)
                .withSpec(spec)
                .withProperties(properties)
                .create();
            
            System.out.println("表创建成功: " + table.location());
            return table;
            
        } catch (AlreadyExistsException e) {
            System.out.println("表已存在，加载现有表");
            return catalog.loadTable(tableId);
        }
    }
    
    /**
     * 追加数据
     */
    public void appendData(Table table) {
        // 注意：实际项目中通常使用 Spark/Flink 写入
        // 这里展示如何使用 API 构建数据
        
        System.out.println("追加数据到表: " + table.name());
        
        // 获取当前快照
        Snapshot currentSnapshot = table.currentSnapshot();
        System.out.println("当前快照ID: " + (currentSnapshot != null ? currentSnapshot.snapshotId() : "无"));
        
        // 注意：Java API 主要用于元数据操作
        // 实际数据写入推荐使用 Spark SQL 或 Flink
    }
    
    /**
     * 读取数据
     */
    public void readData(Table table) {
        System.out.println("\n=== 读取表数据 ===");
        
        // 创建扫描
        TableScan scan = table.newScan();
        
        // 遍历数据文件
        for (FileScanTask task : scan.planFiles()) {
            DataFile dataFile = task.file();
            System.out.println("数据文件: " + dataFile.path());
            System.out.println("  记录数: " + dataFile.recordCount());
            System.out.println("  文件大小: " + dataFile.fileSizeInBytes() + " bytes");
            System.out.println("  分区: " + dataFile.partition());
        }
    }
    
    /**
     * 时间旅行
     */
    public void timeTravel(Table table) {
        System.out.println("\n=== 时间旅行 ===");
        
        // 获取所有快照
        Iterable<Snapshot> snapshots = table.snapshots();
        
        for (Snapshot snapshot : snapshots) {
            System.out.println("快照ID: " + snapshot.snapshotId());
            System.out.println("  操作: " + snapshot.operation());
            System.out.println("  时间: " + new Date(snapshot.timestampMillis()));
            System.out.println("  父快照: " + snapshot.parentId());
        }
        
        // 基于快照ID读取历史数据
        // Snapshot snapshot = table.snapshot(snapshotId);
    }
    
    /**
     * 显示历史
     */
    public void showHistory(Table table) {
        System.out.println("\n=== 表历史 ===");
        
        for (Snapshot snapshot : table.snapshots()) {
            System.out.println(snapshot.snapshotId() + " | " + 
                snapshot.operation() + " | " + 
                new Date(snapshot.timestampMillis()));
        }
    }
}
```

---

## 3. 事务操作 (IcebergTransaction.java)

```java
package com.example.iceberg;

import org.apache.iceberg.*;
import org.apache.iceberg.catalog.*;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.hadoop.conf.Configuration;
import java.util.*;

/**
 * Iceberg 事务操作示例
 */
public class IcebergTransaction {
    
    private final Catalog catalog;
    
    public IcebergTransaction() {
        Map<String, String> props = new HashMap<>();
        props.put("type", "hive");
        props.put("uri", "thrift://localhost:9083");
        this.catalog = new HiveCatalog(new Configuration(), props);
    }
    
    public static void main(String[] args) {
        IcebergTransaction tx = new IcebergTransaction();
        tx.runTransaction();
    }
    
    public void runTransaction() {
        TableIdentifier tableId = TableIdentifier.of("prod_db", "orders");
        
        try {
            // 获取或创建表
            Table table = getOrCreateTable(tableId);
            
            // 开启事务
            Transaction transaction = table.newTransaction();
            
            try {
                // 在事务中执行多个操作
                
                // 1. 读取当前数据（用于判断）
                TableScan scan = table.newScan();
                
                // 2. 写入新数据（实际使用 DataWriter）
                // writeData(transaction, data);
                
                // 3. 提交事务
                transaction.commitTransaction();
                
                System.out.println("事务提交成功!");
                
            } catch (Exception e) {
                // 事务自动回滚
                System.out.println("事务失败: " + e.getMessage());
                throw e;
            }
            
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
    
    private Table getOrCreateTable(TableIdentifier tableId) {
        try {
            return catalog.loadTable(tableId);
        } catch (Exception e) {
            // 创建表示例
            Schema schema = new Schema(
                Types.NestedField.required(1, "order_id", Types.LongType.get()),
                Types.NestedField.required(2, "user_id", Types.LongType.get()),
                Types.NestedField.required(3, "amount", Types.DecimalType.of(10, 2)),
                Types.NestedField.required(4, "created_at", Types.TimestampType.withZone())
            );
            
            return catalog.buildTable(tableId, schema)
                .withProperty("format-version", "2")
                .create();
        }
    }
}
```

---

## 4. 模式演进 (SchemaEvolution.java)

```java
package com.example.iceberg;

import org.apache.iceberg.*;
import org.apache.iceberg.catalog.*;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.hadoop.conf.Configuration;
import java.util.*;

/**
 * Iceberg 模式演进示例
 */
public class SchemaEvolution {
    
    private final Catalog catalog;
    
    public SchemaEvolution() {
        Map<String, String> props = new HashMap<>();
        props.put("type", "hive");
        props.put("uri", "thrift://localhost:9083");
        this.catalog = new HiveCatalog(new Configuration(), props);
    }
    
    public static void main(String[] args) {
        SchemaEvolution evolution = new SchemaEvolution();
        evolution.run();
    }
    
    public void run() {
        TableIdentifier tableId = TableIdentifier.of("prod_db", "users");
        Table table = catalog.loadTable(tableId);
        
        try {
            // 1. 添加列
            addColumn(table);
            
            // 2. 删除列
            // dropColumn(table);
            
            // 3. 重命名列
            // renameColumn(table);
            
            // 4. 更改列类型
            // updateColumnType(table);
            
            // 5. 更改列顺序
            // reorderColumns(table);
            
            System.out.println("模式演进完成!");
            
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
    
    /**
     * 添加列
     */
    public void addColumn(Table table) {
        // 添加顶层列
        table.updateSchema()
            .addColumn("phone", Types.StringType.get(), "手机号")
            .addColumn("address", Types.StringType.get(), "地址")
            .addColumn("city", Types.StringType.get(), "城市")
            .commit();
        
        System.out.println("添加列成功");
    }
    
    /**
     * 添加嵌套字段
     */
    public void addNestedField(Table table) {
        // 需要先添加 struct 类型列
        table.updateSchema()
            .addColumn("properties", Types.StructType.of(
                Types.NestedField.optional(100, "color", Types.StringType.get()),
                Types.NestedField.optional(101, "size", Types.StringType.get())
            ))
            .commit();
        
        // 在 struct 中添加字段
        table.updateSchema()
            .addField("properties.weight", Types.DoubleType.get())
            .commit();
        
        System.out.println("添加嵌套字段成功");
    }
    
    /**
     * 删除列
     */
    public void dropColumn(Table table) {
        table.updateSchema()
            .deleteColumn("phone")
            .deleteColumn("address")
            .commit();
        
        System.out.println("删除列成功");
    }
    
    /**
     * 重命名列
     */
    public void renameColumn(Table table) {
        table.updateSchema()
            .renameColumn("username", "user_name")
            .commit();
        
        System.out.println("重命名列成功");
    }
    
    /**
     * 更改列类型
     */
    public void updateColumnType(Table table) {
        // INT -> LONG, FLOAT -> DOUBLE 等
        table.updateSchema()
            .updateColumnType("age", Types.LongType.get())
            .commit();
        
        System.out.println("更新列类型成功");
    }
}
```

---

## 5. 存储过程调用 (IcebergProcedures.java)

```java
package com.example.iceberg;

import org.apache.iceberg.*;
import org.apache.iceberg.catalog.*;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.hadoop.conf.Configuration;
import java.util.*;

/**
 * Iceberg 存储过程调用示例
 * 注意：存储过程通常通过 Spark SQL 调用
 */
public class IcebergProcedures {
    
    public static void main(String[] args) {
        // 存储过程通常通过 Spark SQL 调用：
        // CALL iceberg_system.expire_snapshots(
        //     table => 'prod_db.users',
        //     older_than => TIMESTAMP '2024-01-01 00:00:00',
        //     retain_last => 10
        // );
        
        System.out.println("存储过程通过 Spark SQL 调用：");
        System.out.println("--------------------------------");
        System.out.println("1. 快照过期:");
        System.out.println("   CALL iceberg_system.expire_snapshots(");
        System.out.println("       table => 'prod_db.users',");
        System.out.println("       older_than => TIMESTAMP '2024-01-01 00:00:00',");
        System.out.println("       retain_last => 10");
        System.out.println("   );");
        
        System.out.println("\n2. 小文件合并:");
        System.out.println("   CALL iceberg_system.compact_table(");
        System.out.println("       table => 'prod_db.users',");
        System.out.println("       options => map(");
        System.out.println("           'min-file-size-bytes', '10485760',");
        System.out.println("           'max-file-size-bytes', '134217728'");
        System.out.println("       )");
        System.out.println("   );");
        
        System.out.println("\n3. 删除孤立文件:");
        System.out.println("   CALL iceberg_system.remove_orphan_files(");
        System.out.println("       table => 'prod_db.users',");
        System.out.println("       older_than => TIMESTAMP '2024-01-01 00:00:00'");
        System.out.println("   );");
        
        System.out.println("\n4. Manifest 重写:");
        System.out.println("   CALL iceberg_system.rewrite_manifests(");
        System.out.println("       table => 'prod_db.users'");
        System.out.println("   );");
    }
}
```

---

## 6. 元数据表查询 (MetadataTables.java)

```java
package com.example.iceberg;

import org.apache.iceberg.*;
import org.apache.iceberg.catalog.*;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.hadoop.conf.Configuration;
import java.util.*;

/**
 * Iceberg 元数据表查询示例
 */
public class MetadataTables {
    
    private final Catalog catalog;
    
    public MetadataTables() {
        Map<String, String> props = new HashMap<>();
        props.put("type", "hive");
        props.put("uri", "thrift://localhost:9083");
        this.catalog = new HiveCatalog(new Configuration(), props);
    }
    
    public static void main(String[] args) {
        MetadataTables meta = new MetadataTables();
        meta.queryMetadataTables();
    }
    
    public void queryMetadataTables() {
        TableIdentifier tableId = TableIdentifier.of("prod_db", "users");
        Table table = catalog.loadTable(tableId);
        
        System.out.println("=== 元数据表查询 ===\n");
        
        // 1. $files - 当前数据文件
        System.out.println("1. $files - 当前数据文件:");
        System.out.println("   (通过 Spark SQL: SELECT * FROM table$files)");
        
        // 2. $manifests - Manifest 清单
        System.out.println("\n2. $manifests - Manifest 清单:");
        System.out.println("   (通过 Spark SQL: SELECT * FROM table$manifests)");
        
        // 3. $snapshots - 快照历史
        System.out.println("\n3. $snapshots - 快照历史:");
        for (Snapshot snapshot : table.snapshots()) {
            System.out.println("   ID: " + snapshot.snapshotId());
            System.out.println("   操作: " + snapshot.operation());
            System.out.println("   时间: " + new Date(snapshot.timestampMillis()));
            System.out.println("   父ID: " + snapshot.parentId());
            System.out.println();
        }
        
        // 4. $partitions - 分区统计
        System.out.println("4. $partitions - 分区统计:");
        System.out.println("   (通过 Spark SQL: SELECT * FROM table$partitions)");
        
        // 5. $current_snapshot - 当前快照
        System.out.println("5. $current_snapshot - 当前快照:");
        Snapshot current = table.currentSnapshot();
        if (current != null) {
            System.out.println("   快照ID: " + current.snapshotId());
            System.out.println("   操作: " + current.operation());
        }
        
        // 6. $schema - 表结构
        System.out.println("\n6. $schema - 表结构:");
        Schema schema = table.schema();
        for (Types.NestedField field : schema.columns()) {
            System.out.println("   " + field.name() + ": " + field.type() + 
                (field.isRequired() ? " (required)" : " (optional)"));
        }
        
        // 7. $specs - 分区规范
        System.out.println("\n7. $specs - 分区规范:");
        for (PartitionSpec spec : table.specs().values()) {
            System.out.println("   Spec ID: " + spec.specId());
            System.out.println("   字段: " + spec.fields());
        }
    }
}
```
