# Apache Iceberg Java API 示例
# 配套文档：docs/06-JavaAPI操作.md

## 1. Maven 依赖

```xml
<dependency>
    <groupId>org.apache.iceberg</groupId>
    <artifactId>iceberg-core</artifactId>
    <version>1.4.2</version>
</dependency>
<dependency>
    <groupId>org.apache.iceberg</groupId>
    <artifactId>iceberg-hive-catalog</artifactId>
    <version>1.4.2</version>
</dependency>
```

---

## 2. 基础表操作

```java
package com.example.iceberg;

import org.apache.iceberg.*;
import org.apache.iceberg.catalog.*;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.hadoop.conf.Configuration;
import java.util.*;

public class IcebergBasicOps {
    
    private final Catalog catalog;
    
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
            
            // 3. 读取数据
            readData(table);
            
            // 4. 时间旅行
            timeTravel(table);
            
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
    
    /**
     * 创建命名空间
     */
    public void createNamespace() {
        Namespace ns = Namespace.of("prod_db");
        try {
            catalog.createNamespace(ns);
            System.out.println("创建命名空间: prod_db");
        } catch (AlreadyExistsException e) {
            System.out.println("命名空间已存在");
        }
    }
    
    /**
     * 创建 Iceberg 表
     */
    public Table createTable() {
        TableIdentifier tableId = TableIdentifier.of("prod_db", "users");
        
        Schema schema = new Schema(
            Types.NestedField.required(1, "user_id", Types.LongType.get(), "用户ID"),
            Types.NestedField.required(2, "username", Types.StringType.get(), "用户名"),
            Types.NestedField.optional(3, "email", Types.StringType.get(), "邮箱"),
            Types.NestedField.required(4, "created_at", Types.TimestampType.withZone(), "创建时间")
        );
        
        PartitionSpec spec = PartitionSpec.builderFor(schema)
            .day("created_at")
            .build();
        
        Map<String, String> properties = new HashMap<>();
        properties.put("format-version", "2");
        
        try {
            Table table = catalog.buildTable(tableId, schema)
                .withSpec(spec)
                .withProperties(properties)
                .create();
            System.out.println("表创建成功: " + table.name());
            return table;
        } catch (AlreadyExistsException e) {
            return catalog.loadTable(tableId);
        }
    }
    
    /**
     * 读取数据
     */
    public void readData(Table table) {
        TableScan scan = table.newScan();
        for (FileScanTask task : scan.planFiles()) {
            DataFile file = task.file();
            System.out.println("文件: " + file.path());
            System.out.println("记录数: " + file.recordCount());
        }
    }
    
    /**
     * 时间旅行
     */
    public void timeTravel(Table table) {
        for (Snapshot snapshot : table.snapshots()) {
            System.out.println("快照ID: " + snapshot.snapshotId());
            System.out.println("操作: " + snapshot.operation());
            System.out.println("时间: " + new Date(snapshot.timestampMillis()));
        }
    }
}
```

---

## 3. 模式演进

```java
/**
 * 模式演进示例
 */
public class SchemaEvolution {
    
    public void addColumn(Table table) {
        table.updateSchema()
            .addColumn("phone", Types.StringType.get(), "手机号")
            .addColumn("address", Types.StringType.get(), "地址")
            .commit();
    }
    
    public void dropColumn(Table table) {
        table.updateSchema()
            .deleteColumn("phone")
            .commit();
    }
    
    public void renameColumn(Table table) {
        table.updateSchema()
            .renameColumn("username", "user_name")
            .commit();
    }
    
    public void updateColumnType(Table table) {
        table.updateSchema()
            .updateColumnType("age", Types.LongType.get())
            .commit();
    }
}
```

---

## 4. 事务操作

```java
/**
 * 事务示例
 */
public class IcebergTransaction {
    
    public void runTransaction(Table table) {
        Transaction transaction = table.newTransaction();
        
        try {
            // 执行操作
            // ...
            
            // 提交
            transaction.commitTransaction();
            System.out.println("事务提交成功!");
            
        } catch (Exception e) {
            // 自动回滚
            throw e;
        }
    }
}
```

---

## 5. 编译运行

```bash
# 编译
mvn clean compile

# 运行
mvn exec:java -Dexec.mainClass="com.example.iceberg.IcebergBasicOps"
```
