# Customer Walkthrough Script — "E-Commerce Performance & Customer Behaviour Analytics" Dashboard

**Purpose:** A spoken presentation script for walking a customer/client through the 6-page analytics dashboard, page by page, explaining what each page shows and what they can expect from it.

**Suggested session length:** 20–25 minutes (about 3 minutes per page) + Q&A.

---

## 1. Opening (1–2 minutes)

> "Thank you for joining today. What I'm going to show you is your **e-commerce analytics dashboard** — a single place where you can see how your business is performing across six connected views: overall performance, customers, products, order fulfilment, payments, and customer satisfaction.
>
> Everything you'll see is built on a **governed, single source of truth** — the same numbers will always reconcile across every page, because every chart reads from the same certified data layer underneath. There are no manual spreadsheet steps and no copy-paste errors in the middle.
>
> The dashboard answers three kinds of questions:
> 1. **How is the business doing overall?** — revenue, orders, trends (Page 1)
> 2. **What's driving it?** — which customers, products, regions, payment methods (Pages 2, 3, 5)
> 3. **How well are we operating?** — delivery performance and customer satisfaction (Pages 4, 6)
>
> Let's start with the Executive Overview."

**Demo tip:** Before diving in, show the page tabs at the top and the filter panel so the customer knows the shape of the tool.

---

## 2. Global Filters — Show First (1 minute)

> "One thing before we start: at any point, you can **slice the entire dashboard** using four global filters — **Purchase Year**, **Customer State**, **Product Category**, and **Order Status**. Pick 2017 only, or only São Paulo customers, or only health & beauty orders — and every relevant page updates together.
>
> One honest note: the **reviews page doesn't have purchase-year information in the source data**, so the year filter doesn't apply there — the review metrics always cover the full review history. We deliberately show you what a filter does and doesn't touch, rather than silently applying it."

**What they can expect:** consistent cross-page filtering, with documented exceptions rather than hidden surprises.

---

## 3. Page 1 — Executive Overview (~3 minutes)

**What's on it:** 6 headline KPIs across the top — Total Merchandise Revenue (BRL 13.59M), Total Orders (99,441), Average Order Value (BRL 160.58), Total Units Sold (112,650), Average Review Score (4.09 / 5), and Total Payment Value (BRL 16.01M) — plus two trend lines (monthly revenue and monthly order volume), an order-status pie, and a Top 10 categories bar.

> "This is your **one-page health check** — the numbers you'd want on a single screen before any deeper question.
>
> Across the full period in the data, the business generated **BRL 13.59 million in merchandise revenue** across roughly **99,000 orders** and **112,650 units sold**, at an **average order value of about BRL 160**.
>
> The two trend charts tell you **when** the business grew — you can see the month-by-month revenue and order volume build-up, including the seasonal spikes. Hovering on any point gives you the exact monthly value.
>
> The pie shows the **order status mix** — the overwhelming majority of orders reach 'delivered', with cancellations and other statuses as small slices. That's a good first signal of operational health, and Page 4 takes it much deeper.
>
> Finally, the bar chart ranks your **top 10 product categories** by revenue. Note the leaders: **health & beauty, watches & gifts, bed/bath/table, sports & leisure, and computers & accessories** — these five alone are worth more than BRL 5 million combined. If you only remember one page, remember this one."

**What they can expect:** instant headline answers, monthly momentum, and the category leaderboard — a boardroom-ready summary.

---

## 4. Page 2 — Customer Analytics (~3 minutes)

**What's on it:** 4 KPIs (Total Customer Records, Total Orders, Total Customer Revenue, Average Customer Spending), customer records and revenue by state, a Top 10 customers table, and a spending-distribution histogram.

> "This page answers: **where does my revenue come from, and what does a typical customer spend?**
>
> The two state charts show your **geographic concentration** — you'll see a handful of states dominate both customer counts and revenue. That's your market map: where demand is proven today, and where white space exists.
>
> The **spending distribution** chart groups customers into spending bands — under BRL 50, 50–99, 100–149, and so on up to BRL 1,000+. This tells you whether you're a many-small-orders business or driven by big-ticket customers, which directly informs pricing and marketing strategy.
>
> The table on the left lists your **top 10 customer records by revenue** — your VIP list for retention outreach.
>
> Now, one important transparency note that we built into the page itself: the source data **cannot verify unique individuals** — the customer-identity field is empty in the raw data. So this page counts **order-linked customer records**, and we deliberately **do not show retention or lifetime-value metrics** that the data can't honestly support. We'd rather show you a smaller set of trustworthy numbers than impressive-looking ones that don't hold up."

**What they can expect:** geography of demand, spending patterns, top customers — with data-honesty caveats stated up front, not hidden in footnotes.

---

## 5. Page 3 — Product Analytics (~3 minutes)

**What's on it:** 4 KPIs (Units Sold, Merchandise Revenue, Average Selling Price, Distinct Products Sold), Top 10 products and Top 10 categories by revenue, revenue contribution by category, units sold by category, ASP by category, and a full table of top products inside each top-5 category.

> "This is your **catalogue performance page** — what sells, how much, and at what price point.
>
> The headline numbers: over **112,000 units sold** across a long-tail catalogue of tens of thousands of distinct products — so knowing your winners matters.
>
> The **top products and top categories** charts identify those winners. Your single best product is a health & beauty item generating about **BRL 63,885** on its own.
>
> The **revenue contribution** chart shows each category's **share of total revenue**. A deliberate design decision here: those percentages are always measured against the **full-period total** — even when you apply filters, the shares stay comparable to the whole business rather than silently recalculating. That means a '9.2%' always means '9.2% of everything', which is what you want when you report these numbers.
>
> The three bottom charts together let you spot strategy patterns: a category can be a **volume leader** (many units), a **revenue leader** (high value), or a **premium player** (high average selling price) — and those are three different conversations with your merchandising team.
>
> Finally, the wide table drills **inside your top 5 categories** and lists the top 10 products in each — a ready-made 'promote these SKUs' shortlist."

**What they can expect:** product and category rankings, share-of-total figures that stay comparable under filters, and an actionable SKU shortlist.

---

## 6. Page 4 — Order & Fulfilment Analytics (~3 minutes)

**What's on it:** KPI row (Total Orders, Delivered Orders, Canceled, Unavailable), delivery KPIs (Average Delivery Time, On-Time Delivery %, Orders with Missing Timestamps), order status pie, actual-vs-estimated delivery comparison, delivery delay by month, order volume by month, and delivery performance by state.

> "This page is your **operations scoreboard** — it answers 'are we delivering what we promised, on time?'
>
> The numbers here are strong: of roughly 99,000 orders, about **97% reach the customer as delivered**, and **93.2% arrive on or before the promised date**.
>
> The **actual vs estimated** bar comparison shows how realistic your promised delivery dates are — if actual consistently beats the estimate, you have promise-date headroom; if not, you know where customer frustration will come from.
>
> The **delivery delay by month** line shows trend: values below zero mean **early** deliveries on average, above zero mean late. You can immediately spot the months where logistics strained.
>
> The **on-time % by state** chart is the operational goldmine — it highlights which regions get measurably worse service, which is exactly where to focus carrier or warehouse decisions.
>
> And again, full transparency: about **2,965 orders have no recorded delivery timestamp**. We show that count openly as a **data-quality indicator** — it doesn't mean failed deliveries, and we exclude those orders from the on-time calculation rather than letting them distort the score. Every denominator is documented on the page itself."

**What they can expect:** delivery reliability at a glance, month-by-month logistics trend, and a state-level heat list for carrier decisions.

---

## 7. Page 5 — Payment Analytics (~3 minutes)

**What's on it:** 6 KPIs (Total Payment Value, Payment Records, Orders with Payments, Average Payment Value, Average Installments, plus a Payment Type filter), payment value and record distribution by type, installment distribution, payment value by month, payment method contribution pie, and average payment value by type.

> "This page answers: **how do my customers actually pay, and what does that mean for cash flow?**
>
> The captured payment value across the period is **BRL 16 million** across about **103,900 payment records** — more records than orders because a single order can be split across multiple payments, like paying part by card and part by voucher.
>
> Two charts compare **value by payment type** and **number of records by type** — you'll see credit card dominates both, but the pie showing each method's **share of total payment value** is the headline for financial reporting.
>
> The **installment distribution** shows how customers split payments over time — the average is about **2.85 installments** per payment. This is directly relevant for cash-flow planning and for promotions like 'buy now, pay in 12x'.
>
> There's a **Payment Type filter right on this page**, so you can isolate just voucher payments or just boleto and see their size and trend independently.
>
> One honest framing we've built in: **payment value is not the same as merchandise revenue** — it includes freight, taxes, and vouchers spread across split payments. So we show it as its own number and **never blend it into the revenue figures** on Page 1. Also, the source data has no payment timestamps, so the monthly trend here uses the **order's purchase month** — clearly labelled so nobody misreads it."

**What they can expect:** payment mix and installment behaviour, a per-method drill-down filter, and cleanly separated financial figures that won't be confused with sales revenue.

---

## 8. Page 6 — Reviews & Customer Satisfaction (~3 minutes)

**What's on it:** 6 KPIs (Total Reviews, Average Score, Five-Star count, One-Star count, Positive %, Negative %), review score distribution, positive-vs-negative comparison bar, monthly review trend, and average score & volume by state.

> "The final page is the **voice of the customer** — what people actually say after the sale.
>
> Nearly **99,000 reviews** with an **average score of 4.09 out of 5** — and **77% of all reviews are positive (4–5 stars)** against about **15% negative (1–2 stars)**. That's a healthy satisfaction profile for an e-commerce operation of this volume.
>
> The **score distribution** bar shows the shape of opinion — you can see whether the 5-star spike or the 1-star spike is the bigger feature. In your case, five-star reviews strongly dominate, and the small one-star tail is the improvement backlog.
>
> The **positive vs negative comparison** simplifies that into one glance — a good slide to quote to stakeholders.
>
> The **monthly trend** tracks review volume over time — useful to correlate with the delivery-delay months on Page 4: satisfaction dips often follow delivery strain.
>
> The two state charts show **where satisfaction is highest and where review volume concentrates** — cross-referencing this with the on-time-by-state chart from Page 4 usually tells a very clear story.
>
> And the definitional honesty applies here too: **orders with no review are never counted as negative** — only actual scored reviews feed the percentages. A handful of reviews with missing timestamps are excluded from the trend only, not from the totals."

**What they can expect:** a defensible satisfaction scorecard, sentiment split, trend over time, and regional satisfaction — all with clean, documented denominators.

---

## 9. Closing & What They Can Expect Overall (1–2 minutes)

> "To summarise what you can expect from this dashboard going forward:
>
> 1. **One trusted source** — every page reads the same governed data layer, so numbers reconcile across pages and over time.
> 2. **Six focused pages** — executive summary, customers, products, operations, payments, satisfaction. Each answers a distinct business question; together they cover the full funnel from order to review.
> 3. **Filters that work everywhere** — year, state, category, and order status slice the analysis consistently, with documented exceptions.
> 4. **Honest numbers** — wherever the source data has a limitation, we show it and label it, rather than hiding it. No metric on this dashboard is computed on a definition it can't support.
>
> I'd suggest we start using Page 1 in your regular leadership meetings, and dig into Pages 3 and 4 for merchandising and logistics decisions. Happy to take questions."

---

## Appendix — Anticipated customer questions & suggested answers

| Likely question | Suggested answer |
| --- | --- |
| "Why is Total Payment Value higher than merchandise revenue?" | Payment value includes freight, taxes, and vouchers, and is spread across split payments. It's shown separately and never blended with revenue. |
| "Can you tell me my repeat-purchase rate?" | Not from this dataset — customer identity fields can't verify unique individuals, so retention metrics are intentionally omitted rather than approximated. |
| "Do the category % change when I filter?" | No — shares are measured against the full-period total by design, so reported percentages stay comparable to the whole business. |
| "What about the ~3,000 orders with missing delivery timestamps?" | They're a data-quality indicator; they're excluded from delivery averages and shown openly rather than silently dropped. |
| "How fresh is the data?" | It refreshes through an automated pipeline ending with a dashboard refresh step; figures shown are the full period in the current dataset. |
| "Can I get this page filtered to just my region?" | Yes — use the Customer State global filter; every page except product analytics responds to it. |

*(All figures quoted in this script are the verified dashboard values for the full data period as of December 2026.)*
