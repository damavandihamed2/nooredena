SELECT
    pho.*,
    obs.base_symbol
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