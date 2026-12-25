SELECT
    pho.date,
    pho.portfolio_id,
    s.flow market_id,
    7 asset_type_id,
    pho.symbol,
    obs.base_symbol,
    pho.side,
    pho.volume,
    pho.total_cost,
    pho.contract_size
FROM nooredenadb.accounting.portfolio_history_option AS pho
LEFT JOIN
(
    SELECT
        call_symbol AS symbol,
        base_symbol
    FROM nooredenadb.tsetmc.options_data_daily
    UNION
    SELECT put_symbol AS symbol,
           base_symbol
    FROM nooredenadb.tsetmc.options_data_daily
    ) AS obs
ON pho.symbol = obs.symbol
left join
nooredenadb.tsetmc.symbols s
on obs.base_symbol = s.symbol
