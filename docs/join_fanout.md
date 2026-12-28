# How a join nearly tripled reported payments while the order count stayed correct

In a CDEBite capstone experiment, I joined orders to item lines and payment attempts on order_id. I still counted 15,500 distinct orders. Yet the query reported €3,292,832.28 in successful payments. Summing successful payments directly from the staged payment records gave €1,104,276.18.

## The comparison

| Measure | Independent baseline | Direct join | Intermediate join |
|---|---:|---:|---:|
| Rows in the order comparison | 15,500 | 43,359 | 15,500 |
| Distinct orders | 15,500 | 15,500 | 15,500 |
| Item lines | 38,754 | 43,359 | 38,754 |
| Units | 77,339 | 86,479 | 77,339 |
| Payment attempts | 17,327 | 43,359 | 17,327 |
| Item subtotals | €1,161,076.37 | €1,298,146.27 | €1,161,076.37 |
| Successful payments | €1,104,276.18 | €3,292,832.28 | €1,104,276.18 |

## Why the errors differed

Imagine one order with three item lines worth €20, €15 and €10. The first €45 payment fails and the second succeeds. Joining the lines and attempts creates six rows. Each line appears twice, so the subtotal becomes €90. The successful attempt appears three times, so even a sum filtered to successful payments gives €135. The distinct order count remains one.

Across the dataset, the direct join overstated item subtotals by €137,069.90 (11.81%) and successful payments by €2,188,556.10 (198.19%). These are calculation errors in a deliberately constructed comparison. They do not indicate actual overcharges, lost cash or profit.

## The change that fixed it

I grouped items and payments separately by order_id in two dbt views before joining them to orders. Each view has a unique, non-null order key. The payment model keeps the attempt count and flags multiple successful payments for review.

```sql
select o.order_id, i.item_subtotal, p.payment_attempts, p.paid_amount
from {{ ref('stg_orders') }} o
left join {{ ref('int_order_items') }} i on i.order_id = o.order_id
left join {{ ref('int_order_payments') }} p on p.order_id = o.order_id
```

I compared the joined sums to the independently calculated totals. Both differences were €0.00. The subtotals cover all orders, including cancellations, while the payment sum covers successes. Each measure needs its own baseline.

For the next join, my first question is how many rows on each side can match a single order. Then I check the totals again after the join.
