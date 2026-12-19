CREATE OR REPLACE TEMP VIEW lite_event_allocation AS
 SELECT e.*,m.trade_date AS first_session
 FROM lite_event_pool e ASOF LEFT JOIN lite_market_sessions m ON e.eligible_on<=m.trade_date;
-- Place month keys in lite_stock_dates(ticker,trade_date); event pool in lite_event_pool, and official V32 dates in lite_market_sessions.
-- Output is sparse; left join these rows by ticker,trade_date. Absent coverage is not true zero news.
CREATE OR REPLACE TEMP VIEW lite_daily_events AS
WITH visible AS (
 SELECT d.ticker,d.trade_date,e.public_on,e.eligible_on,e.kind,e.title,e.event_key,e.major_candidate,e.negative_candidate
 FROM lite_stock_dates d JOIN lite_event_allocation e ON e.ticker=d.ticker AND e.first_session=d.trade_date
), ranked AS (
 SELECT *,row_number() OVER(PARTITION BY ticker,trade_date,(major_candidate OR negative_candidate)
 ORDER BY public_on DESC,eligible_on DESC,event_key) AS rn FROM visible
)
SELECT ticker,trade_date,
 to_json(list(struct_pack(date:=public_on,category:=case when negative_candidate then 'negative_candidate'
 when major_candidate then 'major_candidate' else kind end,headline:=title)
 ORDER BY public_on DESC,eligible_on DESC,event_key)
 FILTER (WHERE major_candidate OR negative_candidate OR rn<=20))::VARCHAR AS events,
 count(*) FILTER(WHERE major_candidate OR negative_candidate)::INTEGER AS major_count,
 count(*) FILTER(WHERE NOT (major_candidate OR negative_candidate) AND rn<=20)::INTEGER AS ordinary_count,
 count(*) FILTER(WHERE NOT (major_candidate OR negative_candidate) AND rn>20)::INTEGER AS dropped_count
FROM ranked GROUP BY 1,2;
