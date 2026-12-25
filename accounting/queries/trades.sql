SELECT
    t.date,
    t.portfolio_id,
    p.name,
    t.broker_id,
    b.broker_name,
    t.symbol,
    t.type,
    sum(t.volume) volume,
    sum(
    	CASE
    		WHEN t.type = 1 THEN t.value
    		ELSE 0
    	END
	) debtor,
	sum(
    	CASE
    		WHEN t.type = 2 THEN t.value
    		ELSE 0
    	END
    ) creditor
FROM nooredenadb.brokers.trades t
LEFT JOIN
nooredenadb.accounting.portfolios p
on p.id = t.portfolio_id
LEFT JOIN
nooredenadb.brokers.brokers b
on b.broker_id = t.broker_id
LEFT JOIN
nooredenadb.tsetmc.symbols s
on s.symbol = t.symbol
where
    t.date >= '1404/11/01' and
    t.date <= '1405/08/30' and
    LEFT(t.symbol, 1) NOT IN (N'ض', N'ط')
group by
    t.date,
    t.portfolio_id,
    p.name,
    t.broker_id,
    b.broker_name,
    t.symbol,
    t.type
ORDER BY
    t.[date],
    t.[portfolio_id],
    t.[broker_id];
