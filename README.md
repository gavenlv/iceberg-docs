# Apache Iceberg 学习指南

> 从零到专家，系统学习 Apache Iceberg

## 📚 学习路径

| 章节 | 内容 | 文档 | 代码 |
|------|------|------|------|
| 1 | 基础入门 | [基础入门](./docs/01-基础入门.md) | - |
| 2 | 核心原理 | [核心原理](./docs/02-核心原理.md) | - |
| 3 | 架构设计 | [架构设计](./docs/03-架构设计.md) | - |
| 4 | 环境搭建 | [环境搭建](./docs/04-环境搭建.md) | [04-环境搭建](./code/04-环境搭建/) |
| 5 | Spark SQL 操作 | [Spark SQL](./docs/05-SparkSQL操作.md) | [05-SparkSQL操作](./code/05-SparkSQL操作/) |
| 6 | Java API 操作 | [Java API](./docs/06-JavaAPI操作.md) | [06-JavaAPI操作](./code/06-JavaAPI操作/) |
| 7 | Python 操作 | [Python](./docs/07-Python操作.md) | [07-Python操作](./code/07-Python操作/) |
| 8 | Flink 操作 | [Flink](./docs/08-Flink操作.md) | [08-Flink操作](./code/08-Flink操作/) |
| 9 | 进阶主题 | [进阶主题](./docs/09-进阶主题.md) | - |
| 10 | 最佳实践 | [最佳实践](./docs/10-最佳实践.md) | - |
| 11 | 系统集成 - 查询引擎 | [查询引擎](./docs/11-系统集成-查询引擎.md) | - |
| 12 | 系统集成 - 数据写入 | [数据写入](./docs/12-系统集成-数据写入.md) | - |
| 13 | 系统集成 - OLAP引擎 | [OLAP引擎](./docs/13-系统集成-OLAP引擎.md) | - |
| 14 | 系统集成 - 数据建模 | [数据建模](./docs/14-系统集成-数据建模.md) | - |

---

## 🚀 快速开始

### 1. 启动环境

```bash
cd code/04-环境搭建
docker-compose up -d
```

### 2. 执行示例

```bash
# 连接到 Spark
docker exec -it iceberg-spark-master spark-sql \
  --packages org.apache.iceberg:iceberg-spark3-runtime:1.4.2 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.iceberg=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.iceberg.type=hive \
  --conf spark.sql.catalog.iceberg.uri=thrift://hive-metastore:9083

# 执行 SQL (在 spark-sql 中运行)
source /path/to/code/05-SparkSQL操作/iceberg-spark.sql
```

---

## 📁 项目结构

```
iceberg-docs/
├── README.md                              # 本文件
├── docs/                                  # 文档目录 (14章)
│   ├── 01-基础入门.md
│   ├── 02-核心原理.md
│   ├── 03-架构设计.md
│   ├── 04-环境搭建.md
│   ├── 05-SparkSQL操作.md
│   ├── 06-JavaAPI操作.md
│   ├── 07-Python操作.md
│   ├── 08-Flink操作.md
│   ├── 09-进阶主题.md
│   ├── 10-最佳实践.md
│   ├── 11-系统集成-查询引擎.md
│   ├── 12-系统集成-数据写入.md
│   ├── 13-系统集成-OLAP引擎.md
│   └── 14-系统集成-数据建模.md
└── code/                                  # 代码目录 (与章节对应)
    ├── 04-环境搭建/
    │   └── docker-compose.yml
    ├── 05-SparkSQL操作/
    │   └── iceberg-spark.sql
    ├── 06-JavaAPI操作/
    │   └── IcebergExamples.java
    ├── 07-Python操作/
    │   └── iceberg_examples.py
    └── 08-Flink操作/
        └── IcebergFlinkExamples.java
```

---

## 📖 文档与代码对应

| 文档 | 代码文件 |
|------|----------|
| 04-环境搭建.md | code/04-环境搭建/docker-compose.yml |
| 05-SparkSQL操作.md | code/05-SparkSQL操作/iceberg-spark.sql |
| 06-JavaAPI操作.md | code/06-JavaAPI操作/IcebergExamples.java |
| 07-Python操作.md | code/07-Python操作/iceberg_examples.py |
| 08-Flink操作.md | code/08-Flink操作/IcebergFlinkExamples.java |

---

## 📖 学习内容概览

### 第1-3章：理论基础
- 核心概念、与 Delta Lake/Hive 对比
- 隐藏分区、快照机制、ACID 事务、时间旅行（详细原理图）
- 分层架构，元数据结构、Catalog 集成（详细架构图）

### 第4章：环境搭建
- Docker Compose 一键部署
- 本地开发环境
- Kubernetes 部署
- 云存储集成

### 第5-8章：实践操作
- Spark SQL 完整操作指南
- Java API 编程
- Python (PyIceberg) 开发
- Flink 实时写入

### 第9-10章：进阶与优化
- 模式演进、分区演进、存储过程
- 表设计、写入优化、查询优化
- 监控与运维

### 第11-14章：系统集成
- **查询引擎**: Presto、Trino、Athena、Databricks
- **数据写入**: Flink、Spark Streaming、Kafka Connect
- **OLAP引擎**: Apache Doris、ClickHouse、StarRocks
- **数据建模**: DBT

---

## 🔗 官方资源

- [Apache Iceberg 官方文档](https://iceberg.apache.org/docs/latest/)
- [GitHub 仓库](https://github.com/apache/iceberg)
- [Iceberg Summit](https://www.youtube.com/@ApacheIceberg)

---

*持续更新中...*
