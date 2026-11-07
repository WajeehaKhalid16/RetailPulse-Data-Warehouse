-- =====================================================================
-- olap_queries.sql
-- DS3003 & DS3004 Data Warehousing & BI - Practical Project (Fall 2026)
-- DW Analysis, Section 10: OLAP queries Q1 - Q20 on the star schema
-- (Fact_Sales + Dim_Customer, Dim_Product, Dim_Supplier, Dim_Store, Dim_Time).
--
-- Rules followed (Section 10 and approved decisions):
--   * One Fact_Sales row = one transaction = one product in one shopping cart
--     (Sections 2 and 6.2). A shopping cart is one transaction_id.
--   * Revenue is always the revenue STORED on Fact_Sales (never quantity x price here).
--   * Every dimension is joined through its surrogate key.
--   * Growth / volatility = percentage change from the previous period:
--       (current - previous) / previous x 100.
--     It is computed only when the previous row is the immediately preceding
--     calendar month (Q9, Q15) or quarter (Q12); otherwise it is NULL, and it is
--     NULL for the first period. Periods are ordered by year, then month/quarter,
--     so December 2010 is followed by January 2011.
--   * "The loaded year" uses the dates actually loaded in the DW:
--       1 December 2010 08:26 to 9 December 2011 12:50.
--     December 2010 is included (Section 10: "use the dates that are actually
--     loaded"). Partial periods:
--       December 2010 = 1-23 Dec 2010 (the last 2010 sale is on 23 Dec 2010),
--       December 2011 = 1-9 Dec 2011 (the file ends on 9 Dec 2011),
--       2010 Q4 contains December 2010 only.
--   * Weekday = Monday-Friday, Weekend = Saturday-Sunday (Section 8). The cleaned
--     data has no sales on Saturdays, so "Weekend" rows are Sundays.
--   * "Top 5" rankings use row_number(): exactly five rows per group; equal
--     revenue is ordered by product_id (Q1, Q11) or occupation (Q5).
--   * MySQL 8.0 is required (WITH, window functions, ROLLUP with GROUPING()).
--
-- Run with:  mysql -u root -p retail_dw < Queries-DW/olap_queries.sql
-- (Q20 creates the view STORE_QUARTERLY_SALES; all other queries only read.)
-- =====================================================================

use retail_dw;


-- ---------------------------------------------------------------------
-- Q1. Top revenue-generating products on weekdays and weekends with
--     monthly drill-down.
-- Step 1 ranks products by their total revenue separately for weekdays and
-- weekends over the loaded dates (1 Dec 2010 - 9 Dec 2011) and keeps the top 5
-- of each (ties: lower product_id first). Step 2 drills those products down by
-- month (year + month). Q11 is different: it ranks inside EACH month.
-- ---------------------------------------------------------------------
with product_day_type as (
    select t.day_type,
           f.product_key,
           p.product_id,
           p.product_name,
           sum(f.revenue) as day_type_revenue,
           row_number() over (partition by t.day_type
                              order by sum(f.revenue) desc, p.product_id) as revenue_rank
    from Fact_Sales f
    join Dim_Time t on t.time_key = f.time_key
    join Dim_Product p on p.product_key = f.product_key
    group by t.day_type, f.product_key, p.product_id, p.product_name
)
select top5.day_type,
       top5.revenue_rank,
       top5.product_id,
       top5.product_name,
       top5.day_type_revenue as total_revenue_for_day_type,
       t.year,
       t.month,
       t.month_name,
       sum(f.revenue) as monthly_revenue
from product_day_type top5
join Fact_Sales f on f.product_key = top5.product_key
join Dim_Time t on t.time_key = f.time_key and t.day_type = top5.day_type
where top5.revenue_rank <= 5
group by top5.day_type, top5.revenue_rank, top5.product_id, top5.product_name, top5.day_type_revenue,
         t.year, t.month, t.month_name
order by top5.day_type, top5.revenue_rank, t.year, t.month;


-- ---------------------------------------------------------------------
-- Q2. Customer demographics by purchase amount with city category.
-- Total purchase amount (revenue) by gender and age group, detailed by city
-- category; gender_age_total repeats the total of each gender + age group.
-- ---------------------------------------------------------------------
select c.gender,
       c.age_group,
       c.city_category,
       sum(f.revenue) as total_purchase_amount,
       sum(sum(f.revenue)) over (partition by c.gender, c.age_group) as gender_age_total
from Fact_Sales f
join Dim_Customer c on c.customer_key = f.customer_key
group by c.gender, c.age_group, c.city_category
order by c.gender, c.age_group, c.city_category;


-- ---------------------------------------------------------------------
-- Q3. Product category sales by occupation.
-- Total sales (revenue) for each product category and customer occupation.
-- ---------------------------------------------------------------------
select p.product_category,
       c.occupation,
       sum(f.revenue) as total_sales
from Fact_Sales f
join Dim_Product p on p.product_key = f.product_key
join Dim_Customer c on c.customer_key = f.customer_key
group by p.product_category, c.occupation
order by p.product_category, total_sales desc, c.occupation;


-- ---------------------------------------------------------------------
-- Q4. Total purchases by gender and age group with quarterly trend.
-- Purchase amount by gender and age group for every loaded quarter:
-- 2010 Q4 (= 1-23 Dec 2010 only), 2011 Q1, Q2, Q3, Q4 (2011 Q4 ends 9 Dec 2011).
-- ---------------------------------------------------------------------
select c.gender,
       c.age_group,
       t.year,
       t.quarter,
       concat(t.year, '-Q', t.quarter) as year_quarter,
       sum(f.revenue) as total_purchase_amount
from Fact_Sales f
join Dim_Customer c on c.customer_key = f.customer_key
join Dim_Time t on t.time_key = f.time_key
group by c.gender, c.age_group, t.year, t.quarter
order by c.gender, c.age_group, t.year, t.quarter;


-- ---------------------------------------------------------------------
-- Q5. Top occupations by product category sales.
-- The top 5 occupations by revenue within each product category
-- (row_number: exactly five; equal revenue ordered by occupation name).
-- ---------------------------------------------------------------------
with category_occupation as (
    select p.product_category,
           c.occupation,
           sum(f.revenue) as total_sales,
           row_number() over (partition by p.product_category
                              order by sum(f.revenue) desc, c.occupation) as occupation_rank
    from Fact_Sales f
    join Dim_Product p on p.product_key = f.product_key
    join Dim_Customer c on c.customer_key = f.customer_key
    group by p.product_category, c.occupation
)
select product_category, occupation_rank, occupation, total_sales
from category_occupation
where occupation_rank <= 5
order by product_category, occupation_rank;


-- ---------------------------------------------------------------------
-- Q6. City category performance by marital status with monthly breakdown.
-- Purchase amount by city category and marital status for each of the latest
-- six months present in the DW. The six months are found from the data
-- (latest year*12+month and the five before it); with the full load these are
-- July 2011 - December 2011 (December 2011 = 1-9 Dec).
-- ---------------------------------------------------------------------
with latest as (
    select max(t.year * 12 + t.month) as last_month_index
    from Fact_Sales f
    join Dim_Time t on t.time_key = f.time_key
)
select c.city_category,
       c.marital_status,
       t.year,
       t.month,
       t.month_name,
       sum(f.revenue) as total_purchase_amount
from Fact_Sales f
join Dim_Customer c on c.customer_key = f.customer_key
join Dim_Time t on t.time_key = f.time_key
cross join latest
where t.year * 12 + t.month between latest.last_month_index - 5 and latest.last_month_index
group by c.city_category, c.marital_status, t.year, t.month, t.month_name
order by c.city_category, c.marital_status, t.year, t.month;


-- ---------------------------------------------------------------------
-- Q7. Average purchase amount by stay duration and gender.
-- Interpretation chosen (the question does not say "per transaction" or
-- "per cart"): average stored revenue per transaction, i.e. per Fact_Sales row.
-- Reason: Section 2 defines a transaction as one product in one shopping cart
-- and Section 6.2 makes one fact row one transaction, so a purchase line is the
-- unit the DW stores. An average per shopping cart would first need cart totals,
-- which the question does not ask for.
-- ---------------------------------------------------------------------
select c.stay_in_current_city_years,
       c.gender,
       round(avg(f.revenue), 2) as average_purchase_amount,
       count(*) as transactions
from Fact_Sales f
join Dim_Customer c on c.customer_key = f.customer_key
group by c.stay_in_current_city_years, c.gender
order by field(c.stay_in_current_city_years, '0', '1', '2', '3', '4+'), c.gender;


-- ---------------------------------------------------------------------
-- Q8. Top revenue-generating cities by product category.
-- City categories A, B and C ranked by revenue inside each product category.
-- ---------------------------------------------------------------------
select p.product_category,
       rank() over (partition by p.product_category order by sum(f.revenue) desc) as city_rank,
       c.city_category,
       sum(f.revenue) as total_revenue
from Fact_Sales f
join Dim_Product p on p.product_key = f.product_key
join Dim_Customer c on c.customer_key = f.customer_key
group by p.product_category, c.city_category
order by p.product_category, city_rank, c.city_category;


-- ---------------------------------------------------------------------
-- Q9. Monthly sales growth by product category.
-- Month-over-month growth % of revenue per product category over the loaded
-- months in date order: Dec 2010, Jan 2011 ... Dec 2011. Growth is NULL for a
-- category's first month and when the category had no sales in the previous
-- calendar month (no comparison across a missing month). Dec 2010 (1-23 Dec)
-- and Dec 2011 (1-9 Dec) are partial months.
-- ---------------------------------------------------------------------
with monthly as (
    select p.product_category,
           t.year,
           t.month,
           t.month_name,
           sum(f.revenue) as monthly_sales
    from Fact_Sales f
    join Dim_Product p on p.product_key = f.product_key
    join Dim_Time t on t.time_key = f.time_key
    group by p.product_category, t.year, t.month, t.month_name
),
ordered as (
    select product_category, year, month, month_name, monthly_sales,
           lag(year * 12 + month) over w as previous_month_index,
           lag(monthly_sales) over w as previous_sales
    from monthly
    window w as (partition by product_category order by year, month)
)
select product_category,
       year,
       month,
       month_name,
       monthly_sales,
       case when previous_month_index = year * 12 + month - 1 then previous_sales end as previous_month_sales,
       case when previous_month_index = year * 12 + month - 1
            then round((monthly_sales - previous_sales) / previous_sales * 100, 2) end as growth_percent
from ordered
order by product_category, year, month;


-- ---------------------------------------------------------------------
-- Q10. Weekend vs. weekday sales by age group.
-- Total sales per age group on weekdays (Mon-Fri) and weekends (Sat-Sun) over
-- the complete loaded date range, 1 Dec 2010 - 9 Dec 2011.
-- The data has no Saturday sales, so weekend_sales are Sunday sales.
-- ---------------------------------------------------------------------
select c.age_group,
       sum(case when t.day_type = 'Weekday' then f.revenue else 0 end) as weekday_sales,
       sum(case when t.day_type = 'Weekend' then f.revenue else 0 end) as weekend_sales,
       sum(f.revenue) as total_sales,
       round(sum(case when t.day_type = 'Weekend' then f.revenue else 0 end) / sum(f.revenue) * 100, 2) as weekend_share_percent
from Fact_Sales f
join Dim_Customer c on c.customer_key = f.customer_key
join Dim_Time t on t.time_key = f.time_key
group by c.age_group
order by field(c.age_group, '0-17', '18-25', '26-35', '36-45', '46-50', '51-55', '55+');


-- ---------------------------------------------------------------------
-- Q11. Top revenue-generating products on weekdays and weekends, grouped by month.
-- Inside EACH loaded month (Dec 2010 ... Dec 2011), the top 5 products by
-- revenue, separately for weekday and weekend sales (ties: lower product_id first).
-- ---------------------------------------------------------------------
with monthly_product as (
    select t.year,
           t.month,
           t.month_name,
           t.day_type,
           p.product_id,
           p.product_name,
           sum(f.revenue) as revenue,
           row_number() over (partition by t.year, t.month, t.day_type
                              order by sum(f.revenue) desc, p.product_id) as revenue_rank
    from Fact_Sales f
    join Dim_Time t on t.time_key = f.time_key
    join Dim_Product p on p.product_key = f.product_key
    group by t.year, t.month, t.month_name, t.day_type, f.product_key, p.product_id, p.product_name
)
select year,
       month,
       month_name,
       day_type,
       revenue_rank,
       product_id,
       product_name,
       revenue
from monthly_product
where revenue_rank <= 5
order by year, month, day_type, revenue_rank;


-- ---------------------------------------------------------------------
-- Q12. Quarterly store revenue growth.
-- Revenue per store per loaded quarter (2010 Q4 = Dec 2010 only, 2011 Q1-Q4,
-- 2011 Q4 ends 9 Dec) and the growth % from the store's previous quarter.
-- Growth is NULL for the first quarter and when the store had no sales in the
-- immediately preceding quarter.
-- ---------------------------------------------------------------------
with quarterly as (
    select s.store_id,
           s.store_name,
           t.year,
           t.quarter,
           sum(f.revenue) as quarterly_revenue
    from Fact_Sales f
    join Dim_Store s on s.store_key = f.store_key
    join Dim_Time t on t.time_key = f.time_key
    group by s.store_id, s.store_name, t.year, t.quarter
),
ordered as (
    select store_id, store_name, year, quarter, quarterly_revenue,
           lag(year * 4 + quarter) over w as previous_quarter_index,
           lag(quarterly_revenue) over w as previous_revenue
    from quarterly
    window w as (partition by store_id order by year, quarter)
)
select store_name,
       year,
       quarter,
       concat(year, '-Q', quarter) as year_quarter,
       quarterly_revenue,
       case when previous_quarter_index = year * 4 + quarter - 1 then previous_revenue end as previous_quarter_revenue,
       case when previous_quarter_index = year * 4 + quarter - 1
            then round((quarterly_revenue - previous_revenue) / previous_revenue * 100, 2) end as growth_percent
from ordered
order by store_id, year, quarter;


-- ---------------------------------------------------------------------
-- Q13. Detailed supplier sales contribution by store and product name.
-- Grouped by store, then supplier, then product name (as the question words it,
-- products that share a name are shown together). For each row: the product's
-- revenue in that store, the supplier's revenue in that store, and the
-- supplier's contribution as a percentage of the store's revenue.
-- ---------------------------------------------------------------------
select s.store_name,
       sp.supplier_name,
       p.product_name,
       sum(f.revenue) as product_revenue,
       sum(sum(f.revenue)) over (partition by s.store_key, sp.supplier_key) as supplier_revenue_in_store,
       round(sum(sum(f.revenue)) over (partition by s.store_key, sp.supplier_key)
             / sum(sum(f.revenue)) over (partition by s.store_key) * 100, 2) as supplier_contribution_percent
from Fact_Sales f
join Dim_Store s on s.store_key = f.store_key
join Dim_Supplier sp on sp.supplier_key = f.supplier_key
join Dim_Product p on p.product_key = f.product_key
group by s.store_key, s.store_name, sp.supplier_key, sp.supplier_name, p.product_name
order by s.store_name, sp.supplier_name, p.product_name;


-- ---------------------------------------------------------------------
-- Q14. Seasonal analysis of product sales.
-- Total sales for each product, drilled down by season
-- (Spring Mar-May, Summer Jun-Aug, Fall Sep-Nov, Winter Dec-Feb).
-- Winter covers Dec 2010, Jan-Feb 2011 and 1-9 Dec 2011.
-- ---------------------------------------------------------------------
select p.product_id,
       p.product_name,
       sum(case when t.season = 'Spring' then f.revenue else 0 end) as spring_sales,
       sum(case when t.season = 'Summer' then f.revenue else 0 end) as summer_sales,
       sum(case when t.season = 'Fall' then f.revenue else 0 end) as fall_sales,
       sum(case when t.season = 'Winter' then f.revenue else 0 end) as winter_sales,
       sum(f.revenue) as total_sales
from Fact_Sales f
join Dim_Product p on p.product_key = f.product_key
join Dim_Time t on t.time_key = f.time_key
group by p.product_key, p.product_id, p.product_name
order by total_sales desc, p.product_id;


-- ---------------------------------------------------------------------
-- Q15. Store-wise and supplier-wise monthly revenue volatility.
-- For each store + supplier pair: monthly revenue (Dec 2010 ... Dec 2011) and
-- volatility = % change from the previous month. NULL for the pair's first
-- month and when the pair had no sales in the immediately preceding month.
-- ---------------------------------------------------------------------
with monthly as (
    select s.store_id,
           s.store_name,
           sp.supplier_id,
           sp.supplier_name,
           t.year,
           t.month,
           sum(f.revenue) as monthly_revenue
    from Fact_Sales f
    join Dim_Store s on s.store_key = f.store_key
    join Dim_Supplier sp on sp.supplier_key = f.supplier_key
    join Dim_Time t on t.time_key = f.time_key
    group by s.store_id, s.store_name, sp.supplier_id, sp.supplier_name, t.year, t.month
),
ordered as (
    select store_id, store_name, supplier_id, supplier_name, year, month, monthly_revenue,
           lag(year * 12 + month) over w as previous_month_index,
           lag(monthly_revenue) over w as previous_revenue
    from monthly
    window w as (partition by store_id, supplier_id order by year, month)
)
select store_name,
       supplier_name,
       year,
       month,
       monthly_revenue,
       case when previous_month_index = year * 12 + month - 1 then previous_revenue end as previous_month_revenue,
       case when previous_month_index = year * 12 + month - 1
            then round((monthly_revenue - previous_revenue) / previous_revenue * 100, 2) end as volatility_percent
from ordered
order by store_id, supplier_id, year, month;


-- ---------------------------------------------------------------------
-- Q16. Top 5 products purchased together.
-- A shopping cart is one transaction_id. Each cart's products are first made
-- distinct (a product appearing on several lines of one cart counts once), and
-- each unordered pair is taken once (product_key a < b). So carts_together is
-- the number of DISTINCT carts containing both products. Equal counts are
-- ordered by the two product_ids.
-- ---------------------------------------------------------------------
with cart_product as (
    select distinct transaction_id, product_key
    from Fact_Sales
)
select pa.product_id as product_1_id,
       pa.product_name as product_1_name,
       pb.product_id as product_2_id,
       pb.product_name as product_2_name,
       count(*) as carts_together
from cart_product a
join cart_product b on b.transaction_id = a.transaction_id and a.product_key < b.product_key
join Dim_Product pa on pa.product_key = a.product_key
join Dim_Product pb on pb.product_key = b.product_key
group by a.product_key, b.product_key, pa.product_id, pa.product_name, pb.product_id, pb.product_name
order by carts_together desc, pa.product_id, pb.product_id
limit 5;


-- ---------------------------------------------------------------------
-- Q17. Yearly revenue by store, supplier and product with ROLLUP.
-- Grouped by year, store, supplier and product (product_id, so products that
-- share a name stay separate). GROUPING() labels each level: product rows,
-- supplier subtotals, store subtotals, year totals and the grand total
-- (loaded years: 2010 = 1-23 Dec, 2011 = 1 Jan - 9 Dec).
-- ---------------------------------------------------------------------
select case when grouping(t.year) = 1 then 'GRAND TOTAL'
            when grouping(s.store_name) = 1 then 'YEAR TOTAL'
            when grouping(sp.supplier_name) = 1 then 'STORE SUBTOTAL'
            when grouping(p.product_id) = 1 then 'SUPPLIER SUBTOTAL'
            else 'PRODUCT' end as row_level,
       t.year,
       s.store_name,
       sp.supplier_name,
       p.product_id,
       case when grouping(p.product_id) = 0 then max(p.product_name) end as product_name,
       sum(f.revenue) as yearly_revenue
from Fact_Sales f
join Dim_Time t on t.time_key = f.time_key
join Dim_Store s on s.store_key = f.store_key
join Dim_Supplier sp on sp.supplier_key = f.supplier_key
join Dim_Product p on p.product_key = f.product_key
group by t.year, s.store_name, sp.supplier_name, p.product_id with rollup
order by grouping(t.year), t.year, grouping(s.store_name), s.store_name,
         grouping(sp.supplier_name), sp.supplier_name, grouping(p.product_id), p.product_id;


-- ---------------------------------------------------------------------
-- Q18. Revenue and volume by product for the two halves of the year.
-- For each product and loaded year: quantity and revenue in the first half
-- (H1, Jan-Jun), the second half (H2, Jul-Dec) and the full year. Each year is
-- kept separate so a half-year never mixes two calendar years.
-- 2010 has H2 only (1-23 Dec 2010); 2011 H2 ends 9 Dec 2011.
-- ---------------------------------------------------------------------
select t.year,
       p.product_id,
       p.product_name,
       sum(case when t.half_year = 'H1' then f.quantity else 0 end) as h1_quantity,
       sum(case when t.half_year = 'H1' then f.revenue else 0 end) as h1_revenue,
       sum(case when t.half_year = 'H2' then f.quantity else 0 end) as h2_quantity,
       sum(case when t.half_year = 'H2' then f.revenue else 0 end) as h2_revenue,
       sum(f.quantity) as full_year_quantity,
       sum(f.revenue) as full_year_revenue
from Fact_Sales f
join Dim_Product p on p.product_key = f.product_key
join Dim_Time t on t.time_key = f.time_key
group by t.year, p.product_key, p.product_id, p.product_name
order by t.year, full_year_revenue desc, p.product_id;


-- ---------------------------------------------------------------------
-- Q19. High revenue spikes.
-- Interpretation chosen (the question does not say which days the average is
-- taken over): a product's average daily revenue is the average of its daily
-- revenue on the days on which it was sold (days that have Fact_Sales rows for
-- it). Days without a sale have no fact rows, so they are not counted.
-- Including them would label a large share of all sale days as "spikes",
-- which does not describe high spikes. A product sold on one day only cannot spike.
-- Returns the days whose revenue is greater than twice that product's own
-- daily average.
-- ---------------------------------------------------------------------
with daily as (
    select f.product_key,
           t.full_date,
           sum(f.revenue) as daily_revenue
    from Fact_Sales f
    join Dim_Time t on t.time_key = f.time_key
    group by f.product_key, t.full_date
),
with_average as (
    select product_key,
           full_date,
           daily_revenue,
           avg(daily_revenue) over (partition by product_key) as average_daily_revenue,
           count(*) over (partition by product_key) as days_sold
    from daily
)
select p.product_id,
       p.product_name,
       w.full_date as spike_date,
       w.daily_revenue,
       round(w.average_daily_revenue, 3) as average_daily_revenue,
       round(w.daily_revenue / w.average_daily_revenue, 2) as times_average,
       w.days_sold
from with_average w
join Dim_Product p on p.product_key = w.product_key
where w.daily_revenue > 2 * w.average_daily_revenue
order by times_average desc, p.product_id, w.full_date;


-- ---------------------------------------------------------------------
-- Q20. View STORE_QUARTERLY_SALES.
-- MySQL has no materialized views, so a normal view is used (decision A-01;
-- Section 11 says "materialized view", Q20 asks for this view). The view gives
-- total sales per store per quarter. The quarter is kept with its year
-- (2010 Q4 and 2011 Q4 are different quarters). The view has no ORDER BY
-- (MySQL does not keep it); the SELECT that reads the view orders the rows by
-- store name and then by quarter (year, quarter).
-- ---------------------------------------------------------------------
drop view if exists STORE_QUARTERLY_SALES;

create view STORE_QUARTERLY_SALES as
select s.store_name,
       t.year,
       t.quarter,
       concat(t.year, '-Q', t.quarter) as year_quarter,
       sum(f.revenue) as total_sales
from Fact_Sales f
join Dim_Store s on s.store_key = f.store_key
join Dim_Time t on t.time_key = f.time_key
group by s.store_name, t.year, t.quarter;

select store_name, year, quarter, year_quarter, total_sales
from STORE_QUARTERLY_SALES
order by store_name, year, quarter;

-- End of olap_queries.sql
