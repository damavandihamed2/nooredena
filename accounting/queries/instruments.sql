WITH NormalizedSymbols AS (
    SELECT
        s.symbol_id,
        s.symbol AS symbol,
        s.flow AS market_id,
        s.sector,
        s.yval,
        s.active,
        s.final_last_date,
        s.date_,
        s.total_share
    FROM nooredenadb.tsetmc.symbols AS s
),
RankedSymbols AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY symbol
            ORDER BY
                active DESC,
                final_last_date DESC,
                date_ DESC,
                total_share DESC,
                symbol_id DESC
        ) AS rn
    FROM NormalizedSymbols
),
Instruments AS (
    SELECT
        symbol_id,
        symbol,
        symbol AS base_symbol,
        market_id,
        CASE
            WHEN yval = '328' THEN 10
            WHEN yval IN ('315', '380') OR sector = '68' THEN 5
            ELSE 1
        END AS asset_type_id
    FROM RankedSymbols
    WHERE rn = 1
)
SELECT
    i.symbol_id,
    i.symbol,
    i.base_symbol,
    i.market_id,
    m.code AS market,
    i.asset_type_id,
    at.code AS asset_type
FROM Instruments AS i
INNER JOIN nooredenadb.accounting.markets AS m
    ON m.id = i.market_id
INNER JOIN nooredenadb.accounting.asset_types AS at
    ON at.id = i.asset_type_id;
