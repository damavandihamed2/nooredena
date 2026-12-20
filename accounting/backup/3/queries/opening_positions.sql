SELECT
    ph.[date],
    ph.portfolio_id,
    ph.portfolio,
    ph.symbol,
    ph.volume,
    ph.total_cost
FROM nooredenadb.accounting.portfolio_history AS ph
WHERE ph.[date] = ?;