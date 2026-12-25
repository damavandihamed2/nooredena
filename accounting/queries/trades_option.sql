WITH RankedSymbols AS (
    SELECT
        symbol,
        flow,
        ROW_NUMBER() OVER (
            PARTITION BY symbol
            ORDER BY
                active DESC,
                final_last_date DESC,
                date_ DESC,
                total_share DESC,
                symbol_id DESC
        ) AS rn
    FROM nooredenadb.tsetmc.symbols
),

ContractSizes AS (
    SELECT
        [date],
        symbol,
        CASE
            WHEN COUNT(DISTINCT contract_size) = 1
                AND COUNT(contract_size) = COUNT(*)
                AND MIN(contract_size) > 0
            THEN MAX(contract_size)
            ELSE NULL
        END AS contract_size
    FROM nooredenadb.accounting.option_contract_size_historical
    GROUP BY
        [date],
        symbol
),

AggTrades AS (
    SELECT
        t.[date],
        t.portfolio_id,
        t.broker_id,
        t.symbol,

        CASE
            WHEN LEFT(t.symbol, 1) = N'ض' THEN 1
            WHEN LEFT(t.symbol, 1) = N'ط' THEN 2
        END AS option_type_id,

        CASE t.[type]
            WHEN 1 THEN 'BUY'
            WHEN 2 THEN 'SELL'
        END AS [type],

        SUM(CAST(t.volume AS BIGINT)) AS underlying_volume,

        SUM(
            CASE
                WHEN t.[type] = 1
                THEN CAST(t.[value] AS BIGINT)
                ELSE 0
            END
        ) AS debtor,

        SUM(
            CASE
                WHEN t.[type] = 2
                THEN CAST(t.[value] AS BIGINT)
                ELSE 0
            END
        ) AS creditor

    FROM nooredenadb.brokers.trades AS t

    WHERE t.[date] BETWEEN ? AND ?
        AND LEFT(t.symbol, 1) IN (N'ض', N'ط')
        AND t.symbol <> N'طلا'
        AND t.[type] IN (1, 2)

    GROUP BY
        t.[date],
        t.portfolio_id,
        t.broker_id,
        t.symbol,
        t.[type]
)

SELECT
    agt.[date],
    agt.portfolio_id,
    p.name AS portfolio,

    agt.broker_id,
    b.broker_name AS broker,

    s.flow AS market_id,
    m.code AS market,

    CAST(7 AS SMALLINT) AS asset_type_id,
    'OPTION' AS asset_type,

    agt.symbol,
    obs.base_symbol,

    agt.[type],
    agt.option_type_id,
    ot.name AS option_type,

    ocsh.contract_size,

    agt.underlying_volume,

    CASE
        WHEN agt.underlying_volume
            % NULLIF(ocsh.contract_size, 0) = 0
        THEN agt.underlying_volume
            / NULLIF(ocsh.contract_size, 0)
        ELSE NULL
    END AS volume,

    agt.debtor,
    agt.creditor

FROM AggTrades AS agt

LEFT JOIN nooredenadb.accounting.portfolios AS p
    ON p.id = agt.portfolio_id

LEFT JOIN nooredenadb.brokers.brokers AS b
    ON b.broker_id = agt.broker_id

LEFT JOIN nooredenadb.accounting.option_base_symbol AS obs
    ON obs.symbol = agt.symbol

LEFT JOIN RankedSymbols AS s
    ON s.symbol = obs.base_symbol
    AND s.rn = 1

LEFT JOIN nooredenadb.accounting.markets AS m
    ON m.id = s.flow

LEFT JOIN nooredenadb.accounting.option_type AS ot
    ON ot.id = agt.option_type_id

LEFT JOIN ContractSizes AS ocsh
    ON ocsh.[date] = agt.[date]
    AND ocsh.symbol = agt.symbol

ORDER BY
    agt.[date],
    agt.portfolio_id,
    agt.symbol,
    agt.broker_id,
    agt.[type];