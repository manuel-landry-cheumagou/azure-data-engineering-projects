# Semantic model measures (DAX)

All four measures live on `gold_fact_sales`. Paste each one into the
semantic model with **New measure** in the Model view (Step 7 in the
README). Do not write measures on the aggregate tables
(`gold_monthly_revenue`, `gold_top_products`) — they feed one visual
each and are not joined to the fact.

## Total Revenue

```dax
Total Revenue = SUM(gold_fact_sales[total_amount])
```

Format: currency (USD, 2 decimals).
The headline number of the whole report. Every KPI card and the
monthly line chart use it.

## Order Count

```dax
Order Count = DISTINCTCOUNT(gold_fact_sales[order_id])
```

Format: whole number.
Number of distinct orders. `DISTINCTCOUNT`, not `COUNTROWS`, so a
re-loaded order can never be double-counted.

## Average Order Value

```dax
Average Order Value = DIVIDE([Total Revenue], [Order Count])
```

Format: currency (USD, 2 decimals).
Revenue per order. `DIVIDE` returns blank instead of an error when
there are no orders in the filter context (for example, a category
slicer with no orders in the selected month). Referencing the other
two measures by name keeps the definition in one place — if Total
Revenue ever changes, Average Order Value follows it.

## Total Quantity

```dax
Total Quantity = SUM(gold_fact_sales[quantity])
```

Format: whole number.
Total units sold. Used on the Product detail page next to the product
table.

## How to check the measures

In the model view, after adding all four, open a **New table** (DAX
query) and run:

```dax
EVALUATE
ROW(
    "Total Revenue", [Total Revenue],
    "Order Count", [Order Count],
    "Average Order Value", [Average Order Value],
    "Total Quantity", [Total Quantity]
)
```

Compare with the SQL checks in Step 9 of the README — Total Revenue
must equal `SUM(total_amount)` from `gold_fact_sales`, and Order
Count must equal `COUNT(*)` from the same table. If they disagree,
the model is pointing at the wrong table (usually the Warehouse
copy vs the lakehouse copy — pick one source and use it everywhere).
