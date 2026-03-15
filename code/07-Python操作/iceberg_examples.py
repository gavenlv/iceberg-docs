# Apache Iceberg Python (PyIceberg) 示例
# 配套文档：docs/07-Python操作.md

# ============================================================
# 安装依赖
# ============================================================
"""
pip install pyiceberg
pip install pandas pyarrow
"""

# ============================================================
# 1. 连接 Catalog
# ============================================================

from pyiceberg.catalog import load_catalog

# Hive Metastore
def connect_hive_catalog():
    catalog = load_catalog(
        'hive_catalog',
        type='hive',
        uri='thrift://localhost:9083'
    )
    return catalog

# AWS Glue
def connect_glue_catalog():
    catalog = load_catalog(
        'glue_catalog',
        type='glue',
        glue_region='us-east-1'
    )
    return catalog

# ============================================================
# 2. 表操作
# ============================================================

def table_operations(catalog):
    """表操作示例"""
    
    # 创建命名空间
    try:
        catalog.create_namespace('prod_db')
    except Exception as e:
        print(f"命名空间可能已存在: {e}")
    
    # 加载表
    table = catalog.load_table('prod_db.users')
    print(f"表名: {table.name()}")
    print(f"位置: {table.location()}")
    print(f"Schema: {table.schema()}")

# ============================================================
# 3. 数据读取
# ============================================================

def read_data(table):
    """数据读取示例"""
    
    # 基本扫描
    scan = table.scan()
    df = scan.to_pandas()
    print(f"记录数: {len(df)}")
    
    # 过滤扫描
    from pyiceberg.expressions import greater_than, less_than, equal, and_
    
    scan = table.scan(
        row_filter=and_(
            greater_than('age', 20),
            less_than('age', 40),
            equal('status', 'active')
        )
    )
    df = scan.to_pandas()
    print(f"过滤后记录数: {len(df)}")
    
    # 列选择
    scan = table.scan(
        selected_columns=['user_id', 'username', 'email']
    )
    df = scan.to_pandas()

# ============================================================
# 4. 时间旅行
# ============================================================

def time_travel(table):
    """时间旅行示例"""
    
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
    
    # 获取历史
    print("=== 快照历史 ===")
    for snapshot in table.snapshots():
        print(f"快照ID: {snapshot.snapshot_id}")
        print(f"操作: {snapshot.operation}")
        print(f"时间: {snapshot.committed_at}")

# ============================================================
# 5. 元数据查询
# ============================================================

def metadata_queries(table):
    """元数据查询示例"""
    
    # Schema
    print("=== Schema ===")
    for field in table.schema().fields:
        print(f"{field.name}: {field.type}")
    
    # 分区
    print("\n=== 分区 ===")
    for partition in table.partitions():
        print(partition)

# ============================================================
# 6. 主函数
# ============================================================

def main():
    """主函数"""
    
    # 连接 Catalog
    catalog = connect_hive_catalog()
    
    # 加载表
    table = catalog.load_table('prod_db.users')
    
    # 读取数据
    read_data(table)
    
    # 时间旅行
    time_travel(table)
    
    # 元数据查询
    metadata_queries(table)

if __name__ == '__main__':
    main()

# ============================================================
# 完整示例：创建表
# ============================================================

"""
import pandas as pd
import pyarrow as pa

# 定义 Schema
schema = pa.schema([
    ('user_id', pa.int64()),
    ('username', pa.string()),
    ('email', pa.string()),
    ('age', pa.int32()),
    ('created_at', pa.timestamp('us', tz='UTC')),
])

# 创建表
table = catalog.create_table(
    'prod_db.new_users',
    schema=schema,
    location='s3://bucket/warehouse/prod_db/new_users',
    partition_specs=[
        # 分区规范
    ],
    properties={
        'format-version': '2',
    }
)

print(f"表创建成功: {table.name()}")
"""
