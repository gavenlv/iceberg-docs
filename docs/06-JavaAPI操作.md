# 6. Java API 操作

## 6.1 Maven 依赖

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

## 6.2 基础操作

```java
import org.apache.iceberg.*;
import org.apache.iceberg.catalog.*;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.hadoop.conf.Configuration;
import java.util.*;

// 1. 创建 Catalog
Map<String, String> props = new HashMap<>();
props.put("type", "hive");
props.put("uri", "thrift://localhost:9083");
Catalog catalog = new HiveCatalog(new Configuration(), props);

// 2. 创建命名空间
catalog.createNamespace(Namespace.of("prod_db"));

// 3. 定义表结构
Schema schema = new Schema(
    Types.NestedField.required(1, "user_id", Types.LongType.get()),
    Types.NestedField.required(2, "username", Types.StringType.get()),
    Types.NestedField.optional(3, "email", Types.StringType.get())
);

// 4. 定义分区
PartitionSpec spec = PartitionSpec.builderFor(schema)
    .day("created_at")
    .build();

// 5. 创建表
Table table = catalog.buildTable(
    TableIdentifier.of("prod_db", "users"),
    schema)
    .withSpec(spec)
    .withProperty("format-version", "2")
    .create();
```

---

## 6.3 事务操作

```java
// 开启事务
Transaction transaction = table.newTransaction();

try {
    // 执行操作
    // ...
    
    // 提交
    transaction.commitTransaction();
} catch (Exception e) {
    // 自动回滚
    throw e;
}
```

---

## 6.4 模式演进

```java
// 添加列
table.updateSchema()
    .addColumn("phone", Types.StringType.get())
    .commit();

// 删除列
table.updateSchema()
    .deleteColumn("phone")
    .commit();

// 重命名列
table.updateSchema()
    .renameColumn("username", "user_name")
    .commit();

// 更改类型
table.updateSchema()
    .updateColumnType("age", Types.LongType.get())
    .commit();
```

---

## 6.5 元数据查询

```java
// 扫描表
TableScan scan = table.newScan();
for (FileScanTask task : scan.planFiles()) {
    DataFile file = task.file();
    System.out.println("文件: " + file.path());
    System.out.println("记录数: " + file.recordCount());
}

// 快照历史
for (Snapshot snapshot : table.snapshots()) {
    System.out.println("快照ID: " + snapshot.snapshotId());
    System.out.println("操作: " + snapshot.operation());
    System.out.println("时间: " + new Date(snapshot.timestampMillis()));
}
```

---

## 下一步

- [code/java/IcebergExamples.java](../code/java/IcebergExamples.java) - 完整 Java 代码
- [07-Python操作](./07-Python操作.md) - 学习 Python 操作
