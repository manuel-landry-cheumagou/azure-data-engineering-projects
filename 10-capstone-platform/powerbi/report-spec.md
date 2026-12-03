# Power BI report spec — retail sales (Project 10)

This is a build spec, not a `.pbix` file: there is no fake binary here.
Follow it in Power BI Desktop to build the report against the capstone
warehouse. The report reads **only the three `rpt` views** from
`sql/00-reporting-views.sql` — never the raw fact table — so the report
stays fast and the model stays simple.

## Connection

- **Source:** Azure Synapse Analytics dedicated SQL pool (`retaildw`,
  Project 05). Get Data → Azure → Azure Synapse Analytics SQL.
- **Mode:** Import. The data is tiny (5,000 orders in the default batch),
  so Import is fast and the report works offline. DirectQuery is the
  production alternative if the fact table grows past a few million rows.
- **Tables to import:** `rpt.vw_sales_daily`, `rpt.vw_sales_by_category`,
  `rpt.vw_customer_value`. No other tables.
- **Relationships:** `vw_sales_daily[full_date]` → `vw_customer_value`
  has no direct relationship — the three views are independent, one per
  page. If you add a shared date table later, relate it to
  `vw_sales_daily[full_date]` and `vw_customer_value[first_order_date]`.
- **Scheduled refresh:** once a day at 02:30 UTC, after the capstone
  pipeline finishes (see `orchestration/runbook.md`). A refresh takes
  under a minute at this data volume.

## DAX measures

Create these in the `vw_sales_daily` table unless stated otherwise.
All of them work on the views only — no fact-table measures.

```dax
Total Revenue = SUM(vw_sales_daily[total_revenue])

Order Count = SUM(vw_sales_daily[order_count])

Units Sold = SUM(vw_sales_daily[units_sold])

Average Order Value = DIVIDE([Total Revenue], [Order Count])

-- Year-over-year growth. Honest note: the demo data spans about 90
-- days, so this measure is BLANK until a full year of data exists.
-- That is expected — do not "fix" it by inventing a prior year.
Revenue YoY % =
VAR CurrentRevenue = [Total Revenue]
VAR PriorRevenue =
    CALCULATE(
        [Total Revenue],
        SAMEPERIODLASTYEAR(vw_sales_daily[full_date])
    )
RETURN
    DIVIDE(CurrentRevenue - PriorRevenue, PriorRevenue)

-- Revenue share of the selected category (for the category page).
Category Share % =
DIVIDE(
    SUM(vw_sales_by_category[total_revenue]),
    CALCULATE(
        SUM(vw_sales_by_category[total_revenue]),
        ALL(vw_sales_by_category)
    )
)
```

## Page 1 — Overview

The first page anyone opens. One question: "How is the business doing?"

| Visual | Fields | Notes |
|---|---|---|
| KPI card | Total Revenue | Big number, top left |
| KPI card | Order Count | Next to revenue |
| KPI card | Average Order Value | Next to order count |
| Line chart | X: `full_date`, Y: Total Revenue | Daily revenue trend; add a 7-day moving average line if you want, the data is daily so it reads well |
| Bar chart | X: `month_name`, Y: Total Revenue | Monthly totals, chronological order (sort by `month_num`, not alphabetically) |
| Slicer | `full_date` (date range) | Filters the whole page |
| Slicer | `is_weekend` | Weekend vs weekday comparison |

## Page 2 — Sales by category

| Visual | Fields | Notes |
|---|---|---|
| Bar chart | Y: `category`, X: Total Revenue | Sort descending — the best category on top |
| Donut chart | Legend: `category`, Values: Category Share % | Shows the mix at a glance |
| Table | `category`, `product_count`, `order_count`, `units_sold`, Total Revenue, Average Order Value | The detail behind the charts |
| Slicer | `category` | Filters the page |

## Page 3 — Customers

Built on `vw_customer_value`. One row per customer.

| Visual | Fields | Notes |
|---|---|---|
| KPI card | Customer count (COUNTROWS of the view) | Total customers in the view |
| KPI card | Average lifetime value (AVERAGE of `lifetime_value`) | Ignores customers with no orders — the view stores NULL for them, and AVERAGE skips NULLs |
| Bar chart | X: `country`, Y: SUM of `lifetime_value` | Revenue by country |
| Table | `first_name`, `last_name`, `country`, `order_count`, `lifetime_value`, `avg_order_value`, `last_order_date` | Sorted by `lifetime_value` descending — best customers first |
| Slicer | `country` | Filters the page |

## Filters and row-level notes

- **No row-level security (RLS) in this demo.** All data is synthetic,
  so there is nothing to protect. If you adapt this for real data, add
  an RLS role on `country` in the `vw_customer_value` table — one role
  per country, ` [country] = USERPRINCIPALNAME()` is the wrong shape;
  the correct pattern is a mapping table of user → allowed countries
  and a DAX filter `[country] IN VALUES(AllowedCountries[country])`.
- **Do not add a "prior year" to make YoY look populated.** The YoY
  measure is blank until a year of data exists, and that blank is the
  honest answer. Inventing prior-year numbers would make the report a
  fabrication.
- **Currency:** the demo data is in USD. If you present this report to
  anyone, say so on the Overview page (a text box: "Amounts in USD,
  synthetic demo data").
