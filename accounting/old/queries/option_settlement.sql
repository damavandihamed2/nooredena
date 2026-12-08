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
	obs.base_symbol
FROM nooredenadb.brokers.option_settlements os
LEFT JOIN
nooredenadb.accounting.option_base_symbol obs
ON os.symbol = obs.symbol
WHERE date BETWEEN ? AND ?;