# ETL Pipeline: Productivity & Efficiency Loader (Redshift)

## Overview

This script implements an **ETL (Extract, Transform, Load)** pipeline that:

1. **Extracts** data from ACL (`acl_py_util`)
2. **Transforms** and cleans the dataset using Pandas
3. **Loads** the data into an Amazon Redshift table
   (`operations.productivity_and_efficiency`)

---

## Configuration

Environment variables (loaded via `.env`):

* `RS_HOST` → Redshift host
* `RS_DB` → Database name
* `RS_USER` → Username
* `RS_PW` → Password
* `RS_PORT` → Port
* `FULL_TABLE` → Target table (default: `operations.productivity_and_efficiency`)

---

## Schema Definition

### Expected Columns

The pipeline enforces a strict schema:

```
- cluster
- company
- region
- branch
- date,
- bags
- qty_produced
- production_damages
- foc
- deductions
- total_goods_issue_qty
- production_employee_count 
- packing_employee_count
- production_efficiency
- production_efficiency_target
- production_efficiency_attainment
- qty_packed
- packing_efficiency
- packing_efficiency_target
- packing_efficiency_attainment
- branch_capacity,
- actual_yield, yield_target
```

---

##  ETL Process

### 1. Extract

```python
df = acl_py_util.from_an()
```

* Pulls data from ACL
* Stops execution if no data is returned

---

### 2. Transform

#### a) Column Normalization

* Converts all column names to lowercase
* Replaces spaces with underscores

#### b) Column Mapping

Uses `COLUMN_ALIASES` to standardize naming

#### c) Data Cleaning

* Strips whitespace
* Converts `NaN` → `None`

#### d) Data Type Enforcement

* `date` → converted to `DATE`
* Numeric fields → coerced to numeric (`DECIMAL`/`FLOAT`)

#### e) Schema Enforcement

* Missing columns are added as `NULL`
* Final column order is strictly enforced

---

### 3. Load (Redshift)

#### a) Connection

```python
psycopg2.connect(...)
```

#### b) Schema & Table Creation

* Creates schema if not exists
* Creates table if not exists

#### c) Full Refresh Strategy

```sql
TRUNCATE TABLE operations.productivity_and_efficiency;
```

**Important:** This deletes all existing data before inserting new data.

#### d) Bulk Insert

```python
execute_values(...)
```

* Efficient batch insert
* Page size: 2000 rows

---

##  Redshift Table Schema

```sql
- date DATE,
- cluster VARCHAR(50),
- company VARCHAR(100),
- region VARCHAR(50),
- branch VARCHAR(50),
- bags DECIMAL,
- qty_produced DECIMAL,
- production_damages DECIMAL,
- foc DECIMAL,
- deductions DECIMAL,
- total_goods_issue_qty DECIMAL,
- production_employee_count DECIMAL,
- packing_employee_count DECIMAL,
- production_efficiency DECIMAL,
- production_efficiency_target DECIMAL,
- production_efficiency_attainment DECIMAL
- qty_packed DECIMAL,
- packing_efficiency DECIMAL,
- packing_efficiency_target DECIMAL,
- packing_efficiency_attainment DECIMAL
- branch_capacity DECIMAL,
- actual_yield FLOAT8,
- yield_target FLOAT8
```

---

## Logging

The pipeline logs:

* ETL start and completion time
* Number of rows processed
* Missing columns
* Load success or failure

---

## Important Notes

### 1. Full Refresh Behavior

Each run:

* Deletes all existing data
* Reloads from scratch

### 2. Schema Dependency

* Redshift table must match `EXPECTED_COLUMNS`
* Column mismatches can cause insert failures

### 3. Data Type Coercion

* Invalid numeric values → converted to `NULL`

---

## Potential Improvements

* Replace `TRUNCATE` with incremental loading
* Add data validation checks before insert
* Use Redshift `COPY` (via S3) for faster loads
* Add error row logging (reject handling)
* Implement schema drift detection

---

##  Summary

This pipeline:

* Standardizes messy input data
* Enforces a strict schema
* Loads efficiently into Redshift
* Uses a simple and predictable full-refresh strategy

---
