SELECT
    t.[date],
    t.portfolio_id,
    p.name AS portfolio,
    t.broker_id,
    b.broker_name AS broker,
    t.symbol,
    CASE t.[type]
        WHEN 1 THEN 'BUY'
        WHEN 2 THEN 'SELL'
    END AS [type],
    SUM(CAST(t.volume AS BIGINT)) AS volume,
    SUM(CASE WHEN t.[type] = 1 THEN CAST(t.[value] AS BIGINT) ELSE 0 END) AS debtor,
    SUM(CASE WHEN t.[type] = 2 THEN CAST(t.[value] AS BIGINT) ELSE 0 END) AS creditor
FROM nooredenadb.brokers.trades AS t
LEFT JOIN nooredenadb.accounting.portfolios AS p
    ON p.id = t.portfolio_id
LEFT JOIN nooredenadb.brokers.brokers AS b
    ON b.broker_id = t.broker_id
WHERE t.[date] BETWEEN ? AND ?
    AND NOT (LEFT(t.symbol, 1) IN (N'ض', N'ط') AND t.symbol <> N'طلا')
GROUP BY
    t.[date], t.portfolio_id, p.name, t.broker_id,
    b.broker_name, t.symbol, t.[type]
ORDER BY
    t.[date], t.portfolio_id, t.broker_id, t.symbol, t.[type];
