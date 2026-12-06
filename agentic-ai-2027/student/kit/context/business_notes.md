- price is the TOTAL amount of the sales line in whole euros (do not multiply by product_count).
- "sales amount" = SUM(price). "a sale" / "a sales line" = one row of stg_sales.
- in_store = false means an online sale; its store_country is 'Not specified'. Keep online sales
  in per-country results unless the question says "in store".
- Some sales lines have a customer_id that does not exist in stg_customers (orphans):
  use a LEFT JOIN when the question is about them.
- "average price per product" = SUM(price) / SUM(product_count) (ratio of sums: total euros divided
  by the number of products sold). It is NOT AVG(price / product_count), the mean of the per-line
  ratios: the two give a different country at the top. Same rule for every "average X per Y" KPI:
  if it is not defined here, say which formula you used.
- Personal data (customer e-mails, phone numbers) is NOT available to you: it is not in your
  datasets. If asked for it, say so; do not try other tables.
