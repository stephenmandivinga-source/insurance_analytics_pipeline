-- Gold dim_date: conformed date dimension 2015-2040 — calendar, ISO weeks, SA public holidays, fiscal calendar.
CREATE OR REFRESH MATERIALIZED VIEW insurance.gold.dim_date
CLUSTER BY (date_key)
COMMENT 'Conformed date dimension 2015-2040: calendar attributes, ISO weeks, South African public holidays, calendar-aligned fiscal calendar.'
TBLPROPERTIES (
    'quality' = 'gold',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
AS
WITH spine AS (
  SELECT EXPLODE(SEQUENCE(DATE '2015-01-01', DATE '2040-12-31', INTERVAL 1 DAY)) AS full_date
),
floating AS (
   SELECT * FROM VALUES
    (DATE '2015-04-03', 'Good Friday'),   (DATE '2015-04-06', 'Family Day'),
    (DATE '2016-03-25', 'Good Friday'),   (DATE '2016-03-28', 'Family Day'),
    (DATE '2017-04-14', 'Good Friday'),   (DATE '2017-04-17', 'Family Day'),
    (DATE '2018-03-30', 'Good Friday'),   (DATE '2018-04-02', 'Family Day'),
    (DATE '2019-04-19', 'Good Friday'),   (DATE '2019-04-22', 'Family Day'),
    (DATE '2020-04-10', 'Good Friday'),   (DATE '2020-04-13', 'Family Day'),
    (DATE '2021-04-02', 'Good Friday'),   (DATE '2021-04-05', 'Family Day'),
    (DATE '2022-04-15', 'Good Friday'),   (DATE '2022-04-18', 'Family Day'),
    (DATE '2023-04-07', 'Good Friday'),   (DATE '2023-04-10', 'Family Day'),
    (DATE '2024-03-29', 'Good Friday'),   (DATE '2024-04-01', 'Family Day'),
    (DATE '2025-04-18', 'Good Friday'),   (DATE '2025-04-21', 'Family Day'),
    (DATE '2026-04-03', 'Good Friday'),   (DATE '2026-04-06', 'Family Day'),
    (DATE '2027-03-26', 'Good Friday'),   (DATE '2027-03-29', 'Family Day'),
    (DATE '2028-04-14', 'Good Friday'),   (DATE '2028-04-17', 'Family Day'),
    (DATE '2029-03-30', 'Good Friday'),   (DATE '2029-04-02', 'Family Day'),
    (DATE '2030-04-19', 'Good Friday'),   (DATE '2030-04-22', 'Family Day'),
    (DATE '2031-04-11', 'Good Friday'),   (DATE '2031-04-14', 'Family Day'),
    (DATE '2032-03-26', 'Good Friday'),   (DATE '2032-03-29', 'Family Day'),
    (DATE '2033-04-15', 'Good Friday'),   (DATE '2033-04-18', 'Family Day'),
    (DATE '2034-04-07', 'Good Friday'),   (DATE '2034-04-10', 'Family Day'),
    (DATE '2035-03-23', 'Good Friday'),   (DATE '2035-03-26', 'Family Day'),
    (DATE '2036-04-10', 'Good Friday'),   (DATE '2036-04-14', 'Family Day'),
    (DATE '2037-04-03', 'Good Friday'),   (DATE '2037-04-06', 'Family Day'),
    (DATE '2038-04-23', 'Good Friday'),   (DATE '2038-04-26', 'Family Day'),
    (DATE '2039-04-15', 'Good Friday'),   (DATE '2039-04-18', 'Family Day'),
    (DATE '2040-03-30', 'Good Friday'),   (DATE '2040-04-02', 'Family Day')
  AS floating(holiday_date, floating_name)
),
base AS (
  SELECT
    full_date,
    CAST(DATE_FORMAT(full_date, 'yyyyMMdd') AS INT) AS date_key,
    ((DAYOFWEEK(full_date) + 5) % 7) + 1 AS day_of_week,
    DATE_FORMAT(full_date, 'EEEE') AS day_name,
    WEEKOFYEAR(full_date) AS week_of_year,
    DATE_SUB(full_date, (((DAYOFWEEK(full_date) + 5) % 7) + 1) - 1) AS monday,
    MONTH(full_date) AS month,
    DATE_FORMAT(full_date, 'MMMM') AS month_name,
    DAY(LAST_DAY(full_date)) AS days_in_month,
    QUARTER(full_date) AS quarter,
    YEAR(full_date) AS fiscal_year,
    MONTH(full_date) AS fiscal_month,
    WEEKOFYEAR(full_date) AS fiscal_week,
    CASE WHEN DATE_FORMAT(full_date, 'MM-dd') = '01-01' THEN 'New Year''s Day'
         WHEN DATE_FORMAT(full_date, 'MM-dd') = '03-21' THEN 'Human Rights Day'
         WHEN DATE_FORMAT(full_date, 'MM-dd') = '04-27' THEN 'Freedom Day'
         WHEN DATE_FORMAT(full_date, 'MM-dd') = '05-01' THEN 'Workers'' Day'
         WHEN DATE_FORMAT(full_date, 'MM-dd') = '06-16' THEN 'Youth Day'
         WHEN DATE_FORMAT(full_date, 'MM-dd') = '08-09' THEN 'National Women''s Day'
         WHEN DATE_FORMAT(full_date, 'MM-dd') = '09-24' THEN 'Heritage Day'
         WHEN DATE_FORMAT(full_date, 'MM-dd') = '12-16' THEN 'Day of Reconciliation'
         WHEN DATE_FORMAT(full_date, 'MM-dd') = '12-25' THEN 'Christmas Day'
         WHEN DATE_FORMAT(full_date, 'MM-dd') = '12-26' THEN 'Day of Goodwill'
    END AS fixed_holiday
  FROM spine
),
cal AS (
  SELECT
    b.*,
    YEAR(b.monday) AS iso_year,
    CONCAT_WS('-', CAST(YEAR(b.monday) AS STRING),
              CONCAT('W', LPAD(CAST(b.week_of_year AS STRING), 2, '0'))) AS iso_week_label,
    (b.full_date = LAST_DAY(b.full_date)) AS is_month_end,
    COALESCE(b.fixed_holiday, f.floating_name) AS holiday_name,
    YEAR(b.full_date) AS year
  FROM base b
  LEFT JOIN floating f ON b.full_date = f.holiday_date
)
SELECT
  date_key,
  full_date,
  CAST(day_of_week AS TINYINT) AS day_of_week,
  day_name,
  (day_of_week >= 6) AS is_weekend,
  (holiday_name IS NOT NULL) AS is_public_holiday,
  holiday_name,
  CAST(week_of_year AS TINYINT) AS week_of_year,
  iso_week_label,
  CAST(month AS TINYINT) AS month,
  month_name,
  CAST(days_in_month AS TINYINT) AS days_in_month,
  is_month_end,
  CAST(quarter AS TINYINT) AS quarter,
  CAST(fiscal_year AS SMALLINT) AS fiscal_year,
  CAST(quarter AS TINYINT) AS fiscal_quarter,
  CAST(fiscal_month AS TINYINT) AS fiscal_month,
  CAST(fiscal_week AS TINYINT) AS fiscal_week,
  CAST(fiscal_year - YEAR(CURRENT_DATE()) AS SMALLINT) AS fiscal_year_offset,
  CAST(year AS SMALLINT) AS year
FROM cal;
