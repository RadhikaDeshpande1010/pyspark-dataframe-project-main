<div align="center">

# PySpark DataFrame Projects

### Industry-Focused Data Analytics with the Apache Spark DataFrame API

A portfolio of ten analytics projects that use the PySpark DataFrame API to process, transform and analyze structured data in agriculture, aviation, healthcare, media, pharmaceuticals, real estate and more.

[![Python](https://img.shields.io/badge/Python-3.8%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-PySpark-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Last Commit](https://img.shields.io/github/last-commit/RadhikaDeshpande1010/pyspark-dataframe-project-main)](https://github.com/RadhikaDeshpande1010/pyspark-dataframe-project-main/commits/master)

</div>

---

## Table of Contents

- [Overview](#overview)
- [Key Features](#key-features)
- [Projects](#projects)
- [Core Concepts Demonstrated](#core-concepts-demonstrated)
- [Sample Code](#sample-code)
- [Tech Stack](#tech-stack)
- [Getting Started](#getting-started)
- [Repository Structure](#repository-structure)
- [Typical Workflow](#typical-workflow)
- [Roadmap](#roadmap)
- [Contributing](#contributing)
- [License](#license)
- [Author](#author)

---

## Overview

**PySpark DataFrame Projects** is a collection of hands-on data analytics case studies built with Apache Spark's **DataFrame API**. Each project takes on a different industry and shows how to turn raw, structured data into business insights using Spark's distributed, column-based processing.

The repository is intended for:

- **Data engineering learners** who want practical experience with the Spark DataFrame API
- **Job seekers** preparing for data engineering and big data interviews
- **Practitioners** looking for reference implementations of common DataFrame transformation patterns

---

## Key Features

| Feature | Description |
|---|---|
| **Domain diversity** | Ten projects covering ten distinct industries |
| **DataFrame-first approach** | Analyses written in idiomatic, chained PySpark DataFrame code |
| **Business-oriented** | Each project answers real analytical questions, such as trends, rankings, performance and segmentation |
| **Optimized execution** | Uses Spark's Catalyst optimizer and Tungsten execution engine |
| **Self-contained modules** | Each project lives in its own folder and can be run on its own |

---

## Projects

| No. | Project | Domain | Example Analytical Focus |
|:---:|---------|--------|--------------------------|
| 01 | [Agriculture Analytics](pyspark-dataframe-project-main/Agriculture_Analytics) | Agriculture | Crop yield by region, seasonal production, resource usage |
| 02 | [Automotive Analytics](pyspark-dataframe-project-main/Automotive_Analytics) | Automotive | Vehicle sales by brand and model, pricing trends, regional demand |
| 03 | [Aviation Analytics](pyspark-dataframe-project-main/Aviation_Analytics) | Aviation | Flight delays, route performance, airline comparisons |
| 04 | [Education Analytics](pyspark-dataframe-project-main/Education_Analytics) | Education | Student performance, enrollment trends, course outcomes |
| 05 | [Energy Analytics](pyspark-dataframe-project-main/Energy_Analytics) | Energy & Utilities | Consumption patterns, peak demand, source-wise generation |
| 06 | [Healthcare Analytics](pyspark-dataframe-project-main/Healthcare_Analytics) | Healthcare | Patient trends, diagnosis distribution, treatment costs |
| 07 | [Hospitality Analytics](pyspark-dataframe-project-main/Hospitality_Analytics) | Hospitality | Occupancy rates, revenue per room, guest preferences |
| 08 | [Media Analytics](pyspark-dataframe-project-main/Media_Analytics) | Media & Entertainment | Content performance, audience engagement, platform trends |
| 09 | [Pharma Analytics](pyspark-dataframe-project-main/Pharma_Analytics) | Pharmaceuticals | Drug sales, inventory levels, regional distribution |
| 10 | [Real Estate Analytics](pyspark-dataframe-project-main/Real_Estate_Analytics) | Real Estate | Property prices by location, market trends, listing analysis |

---

## Core Concepts Demonstrated

The projects together cover the essential building blocks of the PySpark DataFrame API:

| Category | Operations |
|----------|------------|
| **Data Ingestion** | `spark.read.csv()`, `spark.read.json()`, schema inference, explicit `StructType` schemas |
| **Column Operations** | `select()`, `withColumn()`, `withColumnRenamed()`, `drop()`, `col()`, `lit()` |
| **Filtering & Sorting** | `filter()`, `where()`, `orderBy()`, `sort()`, `limit()` |
| **Conditional Logic** | `when()` / `otherwise()`, derived and categorized columns |
| **Aggregation** | `groupBy()`, `agg()`, `count()`, `sum()`, `avg()`, `min()`, `max()`, `countDistinct()` |
| **Joins** | Inner, left, right and full outer joins across related datasets |
| **Window Functions** | `Window.partitionBy()`, `rank()`, `dense_rank()`, `row_number()`, `lag()`, `lead()` |
| **Data Cleaning** | `na.fill()`, `na.drop()`, `dropDuplicates()`, `cast()` for type conversion |
| **Built-in Functions** | String, date and math functions from `pyspark.sql.functions` |

---

## Sample Code

A typical analysis in this repository looks like this:

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, round, desc

spark = SparkSession.builder.appName("RealEstateAnalytics").getOrCreate()

df = spark.read.csv("data/properties.csv", header=True, inferSchema=True)

avg_price_by_city = (
    df.filter(col("price").isNotNull())
      .groupBy("city")
      .agg(round(avg("price"), 2).alias("avg_price"))
      .orderBy(desc("avg_price"))
)

avg_price_by_city.show()
```

> This is an illustrative example. See each project folder for the actual implementation.

---

## Tech Stack

| Component | Technology |
|-----------|------------|
| Language | Python 3.8+ |
| Processing Engine | Apache Spark (PySpark) |
| Core API | Spark DataFrame API (`pyspark.sql`) |
| Runtime | Java 8 / 11 / 17 (required by Spark) |
| Development Environment | PyCharm / Jupyter Notebook / Databricks |

---

## Getting Started

### Prerequisites

- Python 3.8 or later
- Java Development Kit (JDK) 8, 11 or 17
- `pip` package manager

### Installation

```bash
# Clone the repository
git clone https://github.com/RadhikaDeshpande1010/pyspark-dataframe-project-main.git
cd pyspark-dataframe-project-main

# Create and activate a virtual environment (recommended)
python -m venv venv
source venv/bin/activate        # On Windows: venv\Scripts\activate

# Install PySpark
pip install pyspark
```

### Verify the Setup

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("SetupCheck").master("local[*]").getOrCreate()
spark.createDataFrame([(1, "PySpark"), (2, "DataFrame")], ["id", "name"]).show()
spark.stop()
```

### Run a Project

Go to any project folder and run its script or notebook. For example:

```bash
cd pyspark-dataframe-project-main/Aviation_Analytics
spark-submit <script_name>.py
```

> **Note:** The projects can also be run in **Databricks Community Edition** or **Google Colab** (after `pip install pyspark`) without a local Spark installation.

---

## Repository Structure

```
pyspark-dataframe-project-main/
├── README.md
└── pyspark-dataframe-project-main/
    ├── Agriculture_Analytics/
    ├── Automotive_Analytics/
    ├── Aviation_Analytics/
    ├── Education_Analytics/
    ├── Energy_Analytics/
    ├── Healthcare_Analytics/
    ├── Hospitality_Analytics/
    ├── Media_Analytics/
    ├── Pharma_Analytics/
    └── Real_Estate_Analytics/
```

Each project folder contains its dataset and the PySpark code for that domain's analysis.

---

## Typical Workflow

Every project follows a consistent analytics pipeline:

```mermaid
flowchart LR
    A[Raw Data] --> B[Load into DataFrame]
    B --> C[Clean and Validate]
    C --> D[Transform and Enrich]
    D --> E[Aggregate and Analyze]
    E --> F[Business Insights]
```

1. **Ingest:** load raw data files into a DataFrame with a defined or inferred schema.
2. **Clean:** handle missing values, fix data types and remove duplicates.
3. **Transform:** add derived columns, apply conditional logic and join related datasets.
4. **Analyze:** run aggregations and window functions to compute key metrics.
5. **Report:** present the results as business insights.

---

## Roadmap

- [ ] Add data visualizations of the key insights
- [ ] Include sample output and result summaries in each project folder
- [ ] Write results to **Parquet** and **Delta Lake** formats
- [ ] Add performance tuning examples (partitioning, caching, broadcast joins)
- [ ] Add unit tests for transformations using `pytest`

---

## Related Repositories

| Repository | Focus |
|------------|-------|
| [python-main](https://github.com/RadhikaDeshpande1010/python-main) | Core Python fundamentals |
| [pyspark-rdd-project-main](https://github.com/RadhikaDeshpande1010/pyspark-rdd-project-main) | Analytics with the Spark RDD API |
| [pyspark-dataframe-sql-project-main](https://github.com/RadhikaDeshpande1010/pyspark-dataframe-sql-project-main) | Analytics with DataFrames and Spark SQL |

---

## Contributing

Contributions that improve the quality, accuracy or scope of these projects are welcome.

1. Fork the repository.
2. Create a feature branch: `git checkout -b feature/your-feature-name`
3. Commit your changes: `git commit -m "Describe your change"`
4. Push the branch: `git push origin feature/your-feature-name`
5. Open a Pull Request with a clear description of the change.

To report an error or suggest an improvement, please [open an issue](https://github.com/RadhikaDeshpande1010/pyspark-dataframe-project-main/issues).

---

## Author

**Radhika Deshpande**

- GitHub: [@RadhikaDeshpande1010](https://github.com/RadhikaDeshpande1010)
- LinkedIn: [linkedin.com/in/YOUR-LINKEDIN-ID](https://www.linkedin.com/in/YOUR-LINKEDIN-ID)

If you find this repository useful, please consider giving it a star to support the project.
