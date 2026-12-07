SELECT
	os.portfolio_id,
	os.broker_id,
	os.date,
	os.symbol,
	os.option_type,
	os.contract_size,
	os.strike_price,
	os.type,
	os.exercise_type,
	os.volume,
	os.value,
	obs.base_symbol,
    ps.portfolio_name AS portfolio,
    b.broker_name AS broker
FROM nooredenadb.brokers.option_settlements os
LEFT JOIN
nooredenadb.accounting.option_base_symbol obs
ON os.symbol = obs.symbol
LEFT JOIN nooredenadb.brokers.portfolio_specifics AS ps
    ON os.portfolio_id = ps.portfolio_id
LEFT JOIN nooredenadb.brokers.brokers AS b
    ON os.broker_id = b.broker_id
WHERE os.date BETWEEN ? AND ?;