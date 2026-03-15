# 7. Python 操作 (PyIceberg)

## 7.1 安装

```bash
pip install pyiceberg
pip install pandas pyarrow
```

---

## 7.2 连接 Catalog

```python
from pyiceberg.catalog import load_catalog

# Hive Metastore
catalog = load_catalog(
    'hive_catalog',
    type='hive',
    uri='thrift://localhost:9083'
)

# AWS Glue
catalog = load_catalog(
    'glue_catalog',
    type='glue',
    glue_region='us-east-1'
)
```

---

## 7.3 表操作

```python
# 加载表
table = catalog.load_table('prod_db.users')

# 创建命名空间
catalog.create_namespace('prod_db')
```

---

## 7.4 数据读取

```python
# 基本扫描
scan = table.scan()
df = scan.to_pandas()

# 过滤扫描
from pyiceberg.expressions import greater_than

scan = table.scan(
    row_filter=greater_than('age', 25)
)
df = scan.to_pandas()

# 列选择
scan = table.scan(
    selected_columns=['user_id', 'username', 'email']
)
df = scan.to_pandas()
```

---

## 7.5 时间旅行

```python
# 基于时间戳
scan = table.scan(
    snapshot_timestamp='2024-01-15T10:00:00'
)
df = scan.to_pandas()

# 基于快照ID
scan = table.scan(
    snapshot_id=12345678901234
)
df = scan.to_pandas()
```

---

## 7.6 元数据查询

```python
# 获取历史
for snapshot in table.snapshots():
    print(f"快照ID: {snapshot.snapshot_id}")
    print(f"操作: {snapshot.operation}")

# Schema
print(table.schema())

# 分区
for partition in table.partitions():
    print(partition)
```

---

## 下一步

- [code/python/iceberg_examples.py](../code/python/iceberg_examples.py) - 完整 Python 代码
- [08-Flink操作](./08-Flink操作.md) - 学习 Flink 操作
