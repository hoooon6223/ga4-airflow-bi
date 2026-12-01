{#
  MetricFlow(시멘틱 레이어)가 날짜 축으로 쓰는 날짜 표. 1행 = 하루. 원천 데이터 전 기간(92일).
  view라서 매일 dbt run에 포함돼도 비용이 거의 없다.
#}
{{ config(materialized = 'view') }}

select d as date_day
from unnest(generate_date_array(date '2020-11-01', date '2021-01-31')) as d
