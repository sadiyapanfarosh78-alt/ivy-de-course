# IvyFresh access model

## Who gets what

| Layer  | ivy_analysts                | Owner (data engineer) |
|--------|-----------------------------|-----------------------|
| bronze | No access                   | Full control          |
| silver | No access                   | Full control          |
| gold   | SELECT on store_daily_sales | Full control          |

ivy_analysts also has USE CATALOG on ivyfresh and USE SCHEMA on ivyfresh.gold.

## Masked columns

| Object                     | Columns      | Method       |
|----------------------------|--------------|--------------|
| silver.customers           | email, phone | Column mask  |
| gold.customer_contacts_v   | email, phone | Dynamic view |

Only members of pii_readers see the real values. full_name is tagged as PII but is not masked.

## Row filter

gold.store_daily_sales is filtered by city using gold.city_managers.
Members of sales_admins see all cities. Other users see only the cities listed against their email.

## Why table-level SELECT

New tables in gold are not shared with analysts until access is granted.
