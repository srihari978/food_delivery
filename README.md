# Food Delivery Data Engineering Project

## Project Overview

This is an industry-inspired Food Delivery Data Engineering project based on platforms like Zomato and Swiggy.

The objective is to build an end-to-end data engineering pipeline using PostgreSQL, PySpark, and Databricks.

The project contains **18 relational database tables** representing different business operations in a food delivery platform.

I am developing this project step by step, focusing on data quality, data cleaning, validation, transformation, and analytics.

## Technologies Used

- **Database:** PostgreSQL (Neon)
- **Processing:** PySpark
- **Platform:** Databricks
- **Language:** Python
- **Query Language:** SQL

## Database Structure

The project consists of 18 tables:

1. customers
2. customer_addresses
3. customer_preferences
4. customer_complaints
5. restaurants
6. restaurant_branches
7. restaurant_categories
8. restaurant_menu
9. restaurant_reviews
10. food_items
11. orders
12. order_items
13. payments
14. refunds
15. deliveries
16. delivery_partners
17. order_status_history
18. coupons

All 18 tables have been created and populated with synthetic data in PostgreSQL.

## Project Progress

### Day 1 – Customer Data Cleaning and Validation

**Status: Customer table cleaning in progress**

Started working with the `customers` table using PySpark in Databricks.

### 1. PostgreSQL to Databricks Connection

- Created a Neon PostgreSQL database.
- Created a Databricks PostgreSQL external connection.
- Created a foreign catalog to access PostgreSQL tables.
- Successfully discovered all 18 tables.
- Successfully loaded the customers table into a PySpark DataFrame.

### 2. Schema and Data Inspection

- Inspected the DataFrame schema using `printSchema()`.
- Checked the total number of records.
- Identified column names and data types.
- Displayed sample records for inspection.

### 3. Duplicate Checks

- Checked duplicate customer IDs.
- Checked duplicate email addresses.
- Checked duplicate phone numbers.
- Explored duplicate detection using `groupBy()` and Window functions.
- Understood the difference between NULL values and duplicate values.

### 4. NULL and Missing Value Checks

- Checked NULL customer IDs.
- Checked NULL email addresses.
- Checked NULL values across all columns.
- Checked missing first names.
- Checked missing last names.
- Checked empty strings and whitespace-only names.

### 5. Data Standardization

- Standardized first names using `trim()` and `initcap()`.
- Standardized last names using `trim()` and `initcap()`.
- Converted email addresses into lowercase.
- Removed unwanted spaces from phone numbers.
- Removed hyphens and brackets from phone numbers.
- Handled the Indian country code (+91).

### 6. Data Validation

- Checked phone number format using regular expressions.
- Checked missing dates of birth.
- Explored future date validation.
- Checked distinct gender values.
- Started validating gender against allowed values.
- Inspected customer account statuses (ACTIVE and INACTIVE).
- Started validating account status values.

## Current Project Status

| Component | Status |
|---|---|
| PostgreSQL database setup | Completed |
| Creation of 18 tables | Completed |
| Synthetic data insertion | Completed |
| Databricks connection | Completed |
| Loading customers table | Completed |
| Customer data inspection | Completed |
| Customer data quality checks | In progress |
| Customer data cleaning | In progress |
| Remaining 17 tables | Pending |
| Data transformations and analytics | Upcoming |

## Upcoming Work

1. Complete customer data cleaning and validation.
2. Perform data quality checks on the remaining 17 tables.
3. Apply PySpark transformations.
4. Build a structured data pipeline.
5. Implement data validation and testing.
6. Develop business-level analytical datasets.
7. Build dashboards and derive business insights.
8. Document the complete project.

## Learning Objectives

Through this project, I aim to gain practical experience in:

- Real-world relational database structures.
- Data quality and data validation.
- PySpark DataFrame operations.
- Window functions and deduplication.
- Data transformation and standardization.
- Building scalable data engineering pipelines.

## Project Philosophy

**One table at a time. One step at a time. Consistency over speed.**

This is an ongoing learning project, and I will update this repository as I complete each stage of the pipeline.
