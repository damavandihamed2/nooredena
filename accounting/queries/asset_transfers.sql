SELECT
    t.id AS transfer_id,
    t.date,
    t.symbol,
    t.asset_type_id,
    at.code AS asset_type,
    t.source_portfolio_id,
    src.name AS source_portfolio,
    t.destination_portfolio_id,
    dst.name AS destination_portfolio,
    t.volume,
    t.description
FROM nooredenadb.accounting.asset_transfers AS t
INNER JOIN nooredenadb.accounting.asset_types AS at
    ON t.asset_type_id = at.id
INNER JOIN nooredenadb.accounting.portfolios AS src
    ON t.source_portfolio_id = src.id
INNER JOIN nooredenadb.accounting.portfolios AS dst
    ON t.destination_portfolio_id = dst.id
WHERE t.date BETWEEN ? AND ?
ORDER BY t.date, t.id;