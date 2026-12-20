SELECT
    pho.[date],
    pho.portfolio_id,
    pho.portfolio,
    pho.symbol,
    pho.side,
    pho.volume,
    pho.contract_size,
    pho.total_cost
FROM nooredenadb.accounting.portfolio_history_option AS pho
WHERE ph.[date] = ?;