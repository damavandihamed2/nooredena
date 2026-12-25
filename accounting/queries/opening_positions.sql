SELECT
    ph.[date],
    ph.portfolio_id,
    p.name AS portfolio,
    ph.market_id,
    m.code AS market,
    ph.asset_type_id,
    at.code AS asset_type,
    ph.symbol,
    ph.base_symbol,
    ph.side,
    ph.volume,
    ph.total_cost,
    ph.contract_size,
    ph.corporate_action_id

FROM nooredenadb.accounting.portfolio_history_v2 AS ph

INNER JOIN nooredenadb.accounting.portfolios AS p
    ON p.id = ph.portfolio_id

INNER JOIN nooredenadb.accounting.markets AS m
    ON m.id = ph.market_id

INNER JOIN nooredenadb.accounting.asset_types AS at
    ON at.id = ph.asset_type_id

WHERE ph.[date] = ?
    AND ph.volume > 0
    AND ph.asset_type_id != 7;