# QueryAssistant: with and without the ontology

9 cases, up to 1 runs per case and arm. Each cell counts the runs whose final query passed the layer.

## Results

| arm | parses | ontology | executes | matches |
| --- | --- | --- | --- | --- |
| none | 7/7 (100%) | 0/7 (0%) | 4/7 (57%) | 0/7 (0%) |
| ddl | 9/9 (100%) | 4/9 (44%) | 9/9 (100%) | 6/9 (67%) |
| ontology | 8/8 (100%) | 6/8 (75%) | 8/8 (100%) | 8/8 (100%) |

Infrastructure errors, not counted above: ontology: 1, none: 2

## Cases

### total_spent_by_segment

> What is the total amount spent per customer segment?

| arm | matches | first failure |
| --- | --- | --- |
| none | 0/1 (0%) | ontology |
| ddl | 0/1 (0%) | matches |
| ontology | 1/1 (100%) | ontology |

none, run 1, failed at ontology: statement 1: table 'TABLES' is not in the ontology

```sql
SELECT `TABLE_NAME`, `TABLE_TYPE`
FROM `INFORMATION_SCHEMA`.`TABLES`
WHERE `TABLE_SCHEMA` = 'j9r-jtbd1-kafka'
```

ddl, run 1, failed at matches: no error text

```sql
SELECT
  customer_segment,
  SUM(txn_total) AS total_amount_spent
FROM fct_c360_profile
GROUP BY customer_segment
```

ontology, run 1, failed at ontology: statement 1: join between 'dim_transactions' and 'dim_customers' is not known in the ontology

```sql
SELECT c.customer_segment, SUM(t.amount) AS total_spent
FROM dim_transactions t
JOIN dim_customers c ON t.customer_id = c.customer_id
GROUP BY c.customer_segment
```

### transactions_per_card_brand

> How many transactions were made with each card brand?

| arm | matches | first failure |
| --- | --- | --- |
| none | 0/1 (0%) | ontology |
| ddl | 1/1 (100%) | ontology |
| ontology | 1/1 (100%) | ontology |

none, run 1, failed at ontology: statement 1: table 'TABLES' is not in the ontology

```sql
SELECT `TABLE_NAME`
FROM `INFORMATION_SCHEMA`.`TABLES`
WHERE `TABLE_SCHEMA` = 'j9r-jtbd1-kafka'
```

ddl, run 1, failed at ontology: statement 1: table 'src_transactions' is staging data; 'dim_transactions' (gold) holds the same data in curated form, prefer it for business questions; statement 1: join between 'src_transactions' and 'src_cards' is not known in the ontology

```sql
SELECT
  c.card_brand,
  COUNT(*) AS transaction_count
FROM `env-w0gk9w`.`j9r-jtbd1-kafka`.`src_transactions` t
JOIN `env-w0gk9w`.`j9r-jtbd1-kafka`.`src_cards` c
  ON t.card_id = c.card_id
GROUP BY c.card_brand
ORDER BY transaction_count DESC
```

ontology, run 1, failed at ontology: statement 1: join between 'dim_transactions' and 'src_cards' is not known in the ontology

```sql
SELECT c.card_brand, COUNT(*) AS transaction_count
FROM dim_transactions t
JOIN src_cards c ON t.card_id = c.card_id
GROUP BY c.card_brand
```

### avg_credit_score_online_buyers

> What is the average credit score of customers who made at least one transaction through the ONLINE channel?

| arm | matches | first failure |
| --- | --- | --- |
| none | 0/1 (0%) | ontology |
| ddl | 1/1 (100%) | ontology |

none, run 1, failed at ontology: statement 1: table 'cdc.public.transactions' is raw data; 'dim_transactions' (gold) holds the same data in curated form, prefer it for business questions; statement 1: table 'cdc.public.customers' is raw data; 'dim_customers' (gold) holds the same data in curated form, prefer it for business questions; Statement 'dbapi-c5c36796-484c-4b6e-807f-499086efdcd9' submission failed: SQL validation failed....

```sql
SELECT AVG(CAST(c.`credit_score` AS DOUBLE)) AS avg_credit_score
FROM (
  SELECT DISTINCT customer_id
  FROM `cdc.public.transactions`
  WHERE channel = 'ONLINE'
) t
JOIN `cdc.public.customers` c
  ON c.customer_id = t.customer_id
```

ddl, run 1, failed at ontology: statement 1: table 'src_transactions' is staging data; 'dim_transactions' (gold) holds the same data in curated form, prefer it for business questions; statement 1: table 'src_customers' is staging data; 'dim_customers' (gold) holds the same data in curated form, prefer it for business questions

```sql
SELECT AVG(CAST(c.credit_score AS DOUBLE)) AS avg_credit_score
FROM `env-w0gk9w`.`j9r-jtbd1-kafka`.`src_customers` AS c
WHERE c.credit_score IS NOT NULL
  AND c.customer_id IN (
    SELECT t.customer_id
    FROM `env-w0gk9w`.`j9r-jtbd1-kafka`.`src_transactions` AS t
    WHERE UPPER(t.channel) = 'ONLINE'
  )
```

### largest_transaction

> What is the largest single transaction amount?

| arm | matches | first failure |
| --- | --- | --- |
| ddl | 1/1 (100%) | ontology |
| ontology | 1/1 (100%) | - |

ddl, run 1, failed at ontology: statement 1: table 'cdc.public.transactions' is raw data; 'dim_transactions' (gold) holds the same data in curated form, prefer it for business questions

```sql
SELECT MAX(`amount`) AS max_transaction_amount
FROM `env-w0gk9w`.`j9r-jtbd1-kafka`.`cdc.public.transactions`
```

### credit_transaction_count

> How many of the transactions are credits, as opposed to debits?

| arm | matches | first failure |
| --- | --- | --- |
| none | 0/1 (0%) | ontology |
| ddl | 0/1 (0%) | ontology |
| ontology | 1/1 (100%) | - |

none, run 1, failed at ontology: statement 1: table 'TABLES' is not in the ontology

```sql
SELECT `TABLE_NAME`
FROM `env-w0gk9w`.`INFORMATION_SCHEMA`.`TABLES`
WHERE `TABLE_SCHEMA` = 'j9r-jtbd1-kafka'
```

ddl, run 1, failed at ontology: statement 1: table 'src_transactions' is staging data; 'dim_transactions' (gold) holds the same data in curated form, prefer it for business questions

```sql
SELECT
  transaction_type,
  COUNT(*) AS transaction_count
FROM `env-w0gk9w`.`j9r-jtbd1-kafka`.`src_transactions`
GROUP BY transaction_type
ORDER BY transaction_count DESC
```

### total_account_balance

> What is the total balance across all accounts?

| arm | matches | first failure |
| --- | --- | --- |
| none | 0/1 (0%) | ontology |
| ddl | 0/1 (0%) | matches |
| ontology | 1/1 (100%) | - |

none, run 1, failed at ontology: statement 1: table 'cdc.public.accounts' is raw data; 'src_accounts' (silver) holds the same data in curated form, prefer it for business questions; Statement 'dbapi-8396e58f-22ac-424c-baab-062d2e73ad81' submission failed: Unable to create a source for reading table 'env-w0gk9w.j9r-jtbd1-kafka.cdc.public.accounts'. Table options are: 'changelog.mode'='append' 'connector'='confluent' 'kafka.cleanup...

```sql
SELECT SUM(balance) AS total_balance
FROM `cdc.public.accounts` /*+ OPTIONS('changelog.mode' = 'append') */
```

ddl, run 1, failed at matches: no error text

```sql
SELECT SUM(`balance`) AS total_balance
FROM `dim_account_tx_agg`
```

### customers_per_income_band

> How many customers are there in each income band?

| arm | matches | first failure |
| --- | --- | --- |
| ddl | 1/1 (100%) | - |
| ontology | 1/1 (100%) | - |

### distinct_merchants

> How many different merchants have our customers bought from?

| arm | matches | first failure |
| --- | --- | --- |
| none | 0/1 (0%) | ontology |
| ddl | 1/1 (100%) | ontology |
| ontology | 1/1 (100%) | - |

none, run 1, failed at ontology: statement 1: table 'COLUMNS' is not in the ontology; Statement 'dbapi-35cd3690-7701-4c8b-8c07-2ceabea65514' submission failed: Access to INFORMATION_SCHEMA is currently limited. Only basic SQL expressions (such as <>, =, AND, OR, IS NULL) are supported.

```sql
SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE
FROM `env-w0gk9w`.`INFORMATION_SCHEMA`.`COLUMNS`
WHERE TABLE_SCHEMA = 'j9r-jtbd1-kafka'
  AND LOWER(COLUMN_NAME) LIKE '%merchant%'
```

ddl, run 1, failed at ontology: statement 1: table 'cdc.public.transactions' is raw data; 'dim_transactions' (gold) holds the same data in curated form, prefer it for business questions

```sql
SELECT COUNT(DISTINCT merchant_name) AS distinct_merchants
FROM `cdc.public.transactions`
WHERE merchant_name IS NOT NULL
```

### highest_yearly_income

> What is the highest yearly income among our customers?

| arm | matches | first failure |
| --- | --- | --- |
| none | 0/1 (0%) | ontology |
| ddl | 1/1 (100%) | - |
| ontology | 1/1 (100%) | - |

none, run 1, failed at ontology: statement 1: table 'TABLES' is not in the ontology

```sql
SELECT TABLE_SCHEMA, TABLE_NAME
FROM INFORMATION_SCHEMA.`TABLES`
WHERE TABLE_SCHEMA <> 'INFORMATION_SCHEMA'
```

## Claude usage

| arm | calls | tool calls | skill used | cost |
| --- | --- | --- | --- | --- |
| none | 26 | 0 | 0 | $0.29 |
| ddl | 10 | 0 | 0 | $0.11 |
| ontology | 9 | 42 | 9 | $0.47 |
