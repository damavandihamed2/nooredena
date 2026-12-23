SELECT
    ca.id AS corporate_action_id,
    cc.asset_id,
    TRANSLATE(s.symbol, N'یک', N'يك') AS symbol,
    dd.Jalali_1 AS [date],
    ud.Jalali_1 AS underwriting_end_date,
    rd.Jalali_1 AS registration_date,
    cc.previous_capital,
    cc.new_capital,
    cc.contribution,
    cc.reserve
FROM nooredenadb.rahavard.capital_changes AS cc
INNER JOIN nooredenadb.accounting.corporate_actions AS ca
    ON ca.asset_id = cc.asset_id
    AND ca.[date] = TRY_CONVERT(DATE, LEFT(cc.[date], 10), 23)
LEFT JOIN nooredenadb.rahavard.symbols AS s
    ON s.asset_id = cc.asset_id
LEFT JOIN nooredenadb.extra.dim_date AS dd
    ON dd.Miladi = TRY_CONVERT(DATE, LEFT(cc.[date], 10), 23)
LEFT JOIN nooredenadb.extra.dim_date AS ud
    ON ud.Miladi = TRY_CONVERT(DATE, LEFT(cc.underwriting_end_date, 10), 23)
LEFT JOIN nooredenadb.extra.dim_date AS rd
    ON rd.Miladi = TRY_CONVERT(DATE, LEFT(cc.registration_date, 10), 23)
WHERE cc.new_capital > cc.previous_capital
    AND cc.premium = 0
    AND cc.date > '2025-01-01T00:00:00+03:30'
ORDER BY cc.[date];
