# Apache Iceberg Python 代码示例
# 需要安装: pip install pyiceberg

# ============================================================
# 安装依赖
# ============================================================
"""
pip install pyiceberg
pip install pandas pyarrow
pip install boto3  # AWS S3
pip install adlfs  # Azure Data Lake
pip install gcsfs  # Google Cloud Storage
"""

# ============================================================
# 第一部分：基础连接
# ============================================================

from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import (
    greater_than, less_than, equal, between,
    and_, or_, not_
)
from pyiceberg import (
    Table, Scan, Catalog,
    PartitionField, SortOrder, NullOrder, SortDirection
)
import pandas as pd
import pyarrow as pa


def connect_hive_catalog():
    """连接 Hive Metastore Catalog"""
    catalog = load_catalog(
        'hive_catalog',
        **{
            'type': 'hive',
            'uri': 'thrift://localhost:9083',
        }
    )
    return catalog


def connect_glue_catalog():
    """连接 AWS Glue Catalog"""
    catalog = load_catalog(
        'glue_catalog',
        **{
            'type': 'glue',
            'glue.region': 'us-east-1',
        }
    )
    return catalog


def connect_rest_catalog():
    """连接 REST Catalog"""
    catalog = load_catalog(
        'rest_catalog',
        **{
            'type': 'rest',
            'uri': 'http://localhost:8184',
            'warehouse': 's3://bucket/warehouse',
        }
    )
    return catalog


def connect_nessie_catalog():
    """连接 Nessie Catalog"""
    catalog = load_catalog(
        'nessie_catalog',
        **{
            'type': 'nessie',
            'uri': 'http://localhost:19120',
            'ref': 'main',
        }
    )
    return catalog


# ============================================================
# 第二部分：表操作
# ============================================================

def create_table(catalog: Catalog):
    """创建 Iceberg 表"""
    
    # 定义表结构
    schema = pa.schema([
        ('user_id', pa.int64()),
        ('username', pa.string()),
        ('email', pa.string()),
        ('age', pa.int32()),
        ('created_at', pa.timestamp('us', tz='UTC')),
        ('status', pa.string()),
    ])
    
    # 定义分区
    # PyIceberg 会自动转换为 Iceberg 分区规范
    # 注意：需要使用 Iceberg 的分区转换函数
    
    # 创建命名空间（数据库）
    namespace = 'prod_db'
    try:
        catalog.create_namespace(namespace)
    except Exception as e:
        print(f"命名空间可能已存在: {e}")
    
    # 创建表
    table_name = f'{namespace}.users'
    try:
        table = catalog.create_table(
            table_name,
            schema=schema,
            location='s3://bucket/warehouse/prod_db/users',
            partition_specs=[
                # 按天分区
                # (转换字段名, 分区名, 转换类型)
            ],
            properties={
                'format-version': '2',
                'write.distribution-mode': 'hash',
            }
        )
        print(f"表创建成功: {table_name}")
        return table
    except Exception as e:
        print(f"表可能已存在，加载现有表: {e}")
        return catalog.load_table(table_name)


def load_table(catalog: Catalog, table_name: str) -> Table:
    """加载已存在的表"""
    table = catalog.load_table(table_name)
    print(f"加载表: {table.name()}")
    print(f"  位置: {table.location()}")
    print(f"  Schema: {table.schema()}")
    return table


def drop_table(catalog: Catalog, table_name: str):
    """删除表"""
    catalog.drop_table(table_name)
    print(f"删除表: {table_name}")


# ============================================================
# 第三部分：数据读取
# ============================================================

def basic_scan(table: Table):
    """基本扫描"""
    # 扫描所有数据
    scan = table.scan()
    
    # 转换为 PyArrow
    arrow_table = scan.to_arrow()
    print(f"记录数: {len(arrow_table)}")
    print(arrow_table)
    
    # 转换为 Pandas
    df = scan.to_pandas()
    print(df)


def filter_scan(table: Table):
    """过滤扫描"""
    # 条件过滤
    scan = table.scan(
        row_filter=greater_than('age', 25),
    )
    
    df = scan.to_pandas()
    print(f"age > 25 的记录数: {len(df)}")
    print(df)


def complex_filter(table: Table):
    """复杂过滤"""
    # AND 条件
    scan = table.scan(
        row_filter=and_(
            greater_than('age', 20),
            less_than('age', 40),
            equal('status', 'active')
        ),
    )
    
    df = scan.to_pandas()
    print(df)


def column_selection(table: Table):
    """列选择"""
    # 只选择特定列
    scan = table.scan(
        selected_columns=['user_id', 'username', 'email']
    )
    
    df = scan.to_pandas()
    print(df)


def limit_scan(table: Table):
    """限制返回行数"""
    scan = table.scan(
        limit=100
    )
    
    df = scan.to_pandas()
    print(df)


# ============================================================
# 第四部分：时间旅行
# ============================================================

def time_travel_by_timestamp(table: Table):
    """基于时间戳时间旅行"""
    # 使用 ISO 格式的时间戳
    scan = table.scan(
        snapshot_timestamp='2024-01-15T10:00:00'
    )
    
    df = scan.to_pandas()
    print(f"2024-01-15 10:00:00 时的数据:")
    print(df)


def time_travel_by_snapshot(table: Table):
    """基于快照ID时间旅行"""
    # 先获取快照ID
    snapshots = list(table.snapshots())
    if snapshots:
        snapshot_id = snapshots[0].snapshot_id
        print(f"使用快照ID: {snapshot_id}")
        
        scan = table.scan(
            snapshot_id=snapshot_id
        )
        
        df = scan.to_pandas()
        print(df)


def get_table_history(table: Table):
    """获取表历史"""
    print("=== 表快照历史 ===")
    for snapshot in table.snapshots():
        print(f"快照ID: {snapshot.snapshot_id}")
        print(f"  操作: {snapshot.operation}")
        print(f"  时间: {snapshot.committed_at}")
        print(f"  父快照: {snapshot.parent_id}")
        print()


# ============================================================
# 第五部分：元数据查询
# ============================================================

def query_metadata_tables(catalog: Catalog, table_name: str):
    """查询元数据表"""
    
    table = catalog.load_table(table_name)
    
    # 1. $files - 当前数据文件
    print("=== $files - 当前数据文件 ===")
    files_scan = table.scan_files()
    for file in files_scan:
        print(f"文件: {file}")
    
    # 2. $manifests - Manifest 清单
    print("\n=== $manifests - Manifest 清单 ===")
    manifests = table.manifests()
    for manifest in manifests:
        print(f"Manifest: {manifest}")
    
    # 3. $partitions - 分区统计
    print("\n=== $partitions - 分区统计 ===")
    partitions = table.partitions()
    for partition in partitions:
        print(f"分区: {partition}")
    
    # 4. $schema - 表结构
    print("\n=== $schema - 表结构 ===")
    schema = table.schema()
    print(schema)


# ============================================================
# 第六部分：写入数据
# ============================================================

def write_dataframe(catalog: Catalog, table_name: str, df: pd.DataFrame):
    """使用 DataFrame 写入数据"""
    
    table = catalog.load_table(table_name)
    
    # 方法1: 使用 overwrite 模式覆盖
    # table.overwrite(df)
    
    # 方法2: 使用 append 模式追加
    # table.append(df)
    
    # 方法3: 使用 Spark（推荐大数据量）
    # 建议使用 Spark 进行数据写入
    print(f"写入 {len(df)} 条记录到 {table_name}")
    print("注意: 建议使用 Spark 进行大规模数据写入")


# ============================================================
# 第七部分：使用 Spark 写入（推荐）
# ============================================================

"""
# 对于大规模数据写入，推荐使用 PySpark + Iceberg

from pyspark.sql import SparkSession

def create_spark_session():
    spark = SparkSession.builder \
        .appName("IcebergExamples") \
        .config("spark.sql.extensions", 
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.catalog.iceberg", 
                "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.iceberg.type", "hive") \
        .config("spark.sql.catalog.iceberg.uri", "thrift://localhost:9083") \
        .getOrCreate()
    return spark

def write_with_spark(spark: SparkSession):
    # 创建 DataFrame
    df = spark.createDataFrame([
        (1, 'alice', 'alice@email.com', 25),
        (2, 'bob', 'bob@email.com', 30),
    ], ['user_id', 'username', 'email', 'age'])
    
    # 写入 Iceberg 表
    df.writeTo('prod_db.users').create()
    
    # 或者追加数据
    df.writeTo('prod_db.users').append()
    
    # 或者覆盖数据
    df.writeTo('prod_db.users').overwritePartitions()

def read_with_spark(spark: SparkSession):
    # 读取 Iceberg 表
    df = spark.read.table('prod_db.users')
    df.show()
    
    # 时间旅行
    df = spark.read \
        .option("timestamp-as-of", "2024-01-15 10:00:00") \
        .table('prod_db.users')
    
    # 基于快照ID
    df = spark.read \
        .option("snapshot-id", "12345678901234") \
        .table('prod_db.users')
"""


# ============================================================
# 第八部分：示例代码
# ============================================================

def main():
    """主函数 - 完整示例"""
    
    # 1. 连接 Catalog
    print("=== 1. 连接 Catalog ===")
    try:
        # 尝试连接 Hive Catalog
        catalog = connect_hive_catalog()
        print("Hive Catalog 连接成功!")
    except Exception as e:
        print(f"连接失败: {e}")
        return
    
    # 2. 创建/加载表
    print("\n=== 2. 创建/加载表 ===")
    table_name = 'prod_db.users'
    
    # 如果是已存在的表
    try:
        table = load_table(catalog, table_name)
    except Exception as e:
        print(f"加载表失败，创建新表: {e}")
        table = create_table(catalog)
    
    # 3. 扫描数据
    print("\n=== 3. 扫描数据 ===")
    try:
        basic_scan(table)
    except Exception as e:
        print(f"扫描失败: {e}")
    
    # 4. 过滤扫描
    print("\n=== 4. 过滤扫描 ===")
    try:
        filter_scan(table)
    except Exception as e:
        print(f"过滤扫描失败: {e}")
    
    # 5. 时间旅行
    print("\n=== 5. 时间旅行 ===")
    try:
        get_table_history(table)
    except Exception as e:
        print(f"获取历史失败: {e}")
    
    # 6. 元数据查询
    print("\n=== 6. 元数据查询 ===")
    try:
        query_metadata_tables(catalog, table_name)
    except Exception as e:
        print(f"元数据查询失败: {e}")


if __name__ == '__main__':
    main()
