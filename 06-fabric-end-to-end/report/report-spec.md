# Report spec — retail_sales_report

Build this report on the `retail_semantic_model` (Step 8 in the README).
Two pages, no more. Every visual's fields are listed so the report can
be rebuilt exactly from this spec.

## Page 1 — Overview

Title: **Retail Sales — Overview**. This is the page a reviewer opens
first; it must answer "how much did we sell, and what sold best?" in
one screen.

| # | Visual | Fields | Notes |
|---|---|---|---|
| 1 | Card | **Total Revenue** | Big number, top left. Format: $#,##0. |
| 2 | Card | **Order Count** | Next to Total Revenue. |
| 3 | Card | **Average Order Value** | Next to Order Count. |
| 4 | Line chart | Axis: `gold_dim_date[order_date]` (month level) · Values: **Total Revenue** | Monthly revenue trend. Title: "Revenue by month". |
| 5 | Clustered bar chart | Y-axis: `gold_dim_product[category]` · Values: **Total Revenue** | Title: "Revenue by category". Clicking a bar filters visual 6. |
| 6 | Table | `gold_top_products[product_name]`, `gold_top_products[category]`, `gold_top_products[revenue]`, `gold_top_products[order_count]` | Title: "Top 10 products". Sorted by revenue, descending. |

Filters on this page: none. The whole page is the unfiltered view of
all the data.

## Page 2 — Product detail

Title: **Retail Sales — Product detail**. This page proves the model
filters correctly: pick a category and every number on the page must
follow it.

| # | Visual | Fields | Notes |
|---|---|---|---|
| 1 | Slicer | `gold_dim_product[category]` | Single-select dropdown. Drives every visual on this page. |
| 2 | Card | **Total Revenue** | Must change when the slicer changes — that is the test. |
| 3 | Card | **Total Quantity** | Next to Total Revenue. |
| 4 | Table | `gold_dim_product[product_name]`, `gold_dim_product[category]`, **Total Revenue**, **Order Count** | One row per product in the selected category. Sorted by Total Revenue, descending. |
| 5 | Clustered bar chart | Y-axis: `gold_dim_customer[country]` · Values: **Total Revenue** | Title: "Revenue by customer country". |

Filters on this page: the category slicer (visual 1) only. No
page-level filters.

## How to check the report

1. Page 1, card 1 (**Total Revenue**) must equal
   `SUM(total_amount)` from `gold_fact_sales` (Step 9 in the README).
   If it does not, the semantic model is pointing at the wrong table.
2. Page 1, visual 4 must have one point per month in the data (3 or
   4 points for the default 90-day generator run).
3. Page 2: pick a category in the slicer. Card 2 must drop to that
   category's revenue, and the table must list only that category's
   products. If nothing changes, the relationships in the semantic
   model are wrong (Step 7) — the fact is not filtering the dims.
4. Save the report as `retail_sales_report` in the same workspace as
   the semantic model.
