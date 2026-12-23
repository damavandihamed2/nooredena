DECLARE @StartDate DATE;
DECLARE @EndDate DATE;

SELECT @StartDate = Miladi
FROM nooredenadb.extra.dim_date
WHERE Jalali_1 = ?;

SELECT @EndDate = Miladi
FROM nooredenadb.extra.dim_date
WHERE Jalali_1 = ?;

IF @StartDate IS NULL OR @EndDate IS NULL
    THROW 50001, 'Invalid date provided.', 1;

IF @StartDate > @EndDate
    THROW 50002, 'Invalid date range.', 1;

WITH CombinedTrades AS (

    -- Trades Tadbir Ledger
	SELECT
	    dd.Jalali_1 AS [date],
	    CASE
	        WHEN CHARINDEX(
	            RIGHT(s.RawSymbol, 1) COLLATE Latin1_General_100_BIN2,
	            N'0123456789۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩'
	        ) > 0
	         AND LEN(s.RawSymbol) > 0
	        THEN LEFT(s.RawSymbol, NULLIF(LEN(s.RawSymbol), 0) - 1)
	        ELSE s.RawSymbol
	    END AS [symbol],
	    ttl.[MarketInstrumentTitle] AS [name],
	    ttl.Volume [volume],
	    REPLACE(LEFT(ttl.Description, CHARINDEX(' ', ttl.Description + ' ') - 1), 'ي', 'ی') AS [type],
	    ttl.Description AS [description],
	    ABS(ttl.Debitor) AS [debtor],
	    ABS(ttl.Creditor) AS [creditor],
	    ps.portfolio_name AS [portfolio],
	    b.broker_name AS [broker],
	    ttl.portfolio_id,
	    ttl.broker_id,
	    ttl.row_ AS SortRow
	FROM nooredenadb.brokers.trades_tadbir_ledger AS ttl
	LEFT JOIN nooredenadb.brokers.portfolio_specifics AS ps
	    ON ttl.portfolio_id = ps.portfolio_id
	LEFT JOIN nooredenadb.brokers.brokers AS b
	    ON ttl.broker_id = b.broker_id
	LEFT JOIN nooredenadb.extra.dim_date AS dd
	    ON SUBSTRING(ttl.TransactionDate, 1, 10) = dd.Miladi
	CROSS APPLY (VALUES (REVERSE(ttl.Description))) AS r(ReversedDescription)
	CROSS APPLY (VALUES (CHARINDEX(N')', r.ReversedDescription))) AS p(ClosePos)
	CROSS APPLY (
	    VALUES (CHARINDEX(N'(', r.ReversedDescription, p.ClosePos + 1))
	) AS q(OpenPos)
	CROSS APPLY (
	    VALUES (
	        CASE WHEN p.ClosePos > 0 AND q.OpenPos > p.ClosePos
	             THEN LTRIM(RTRIM(REVERSE(SUBSTRING(
	                 r.ReversedDescription,
	                 p.ClosePos + 1,
	                 CASE WHEN q.OpenPos > p.ClosePos
	                      THEN q.OpenPos - p.ClosePos - 1 ELSE 0 END
	             ))))
	        END
	    )
	) AS s(RawSymbol)
	WHERE TRY_CONVERT(DATE, ttl.TransactionDate) BETWEEN @StartDate AND @EndDate

    UNION ALL

    -- Trades Rayan
	SELECT
	    dd.Jalali_1 AS [date],
        CONCAT(
            CASE
                WHEN tr.bourseAccount LIKE N'ذ%'
                 AND NOT EXISTS (
                     SELECT 1
                     FROM nooredenadb.tsetmc.symbols AS s
                     WHERE s.symbol = tr.bourseAccount
                 )
                THEN SUBSTRING(tr.bourseAccount, 2, 2147483647)
                ELSE tr.bourseAccount
            END,
            CASE
                WHEN tr.comments LIKE N'%تقدم%'
                 AND tr.bourseAccount NOT LIKE N'%ح'
                THEN N'ح'
                ELSE N''
            END
        ) AS [symbol],
	    CASE
	        WHEN p2.pos > 0
	         AND p3.pos > 0
	         AND LEN(c.txt) - p3.pos >= p2.pos
	        THEN LTRIM(RTRIM(SUBSTRING(
	            c.txt,
	            p2.pos + 1,
	            LEN(c.txt) - p3.pos - p2.pos
	        )))
	    END AS [name],
	    tr.qty AS [volume],
	    REPLACE(tr.csTypeName, 'ي', 'ی') AS [type],
	    tr.comments AS [description],
		ABS(tr.debtor) AS [debtor],
	    ABS(tr.creditor) AS [creditor],
	    ps.portfolio_name AS [portfolio],
	    b.broker_name AS [broker],
	    tr.portfolio_id,
	    tr.broker_id,
	    tr.row_ AS SortRow
	FROM nooredenadb.brokers.trades_rayan AS tr
	LEFT JOIN nooredenadb.brokers.portfolio_specifics AS ps
	    ON tr.portfolio_id = ps.portfolio_id
	LEFT JOIN nooredenadb.brokers.brokers AS b
	    ON tr.broker_id = b.broker_id
	LEFT JOIN nooredenadb.extra.dim_date AS dd
	    ON tr.transactionDate = dd.Jalali_1
	CROSS APPLY (VALUES (LTRIM(RTRIM(tr.comments)))) AS c(txt)
	CROSS APPLY (VALUES (CHARINDEX(' ', c.txt))) AS p1(pos)
	CROSS APPLY (VALUES (
	    CASE
	        WHEN p1.pos > 0 THEN CHARINDEX(' ', c.txt, p1.pos + 1)
	        ELSE 0
	    END
	)) AS p2(pos)
	CROSS APPLY (VALUES (CHARINDEX('-', REVERSE(c.txt)))) AS p3(pos)
	WHERE
        dd.Miladi BETWEEN @StartDate AND @EndDate
	    AND comments NOT LIKE '%کارمزد%'
),
AggregatedTrades AS (
    SELECT
        [date],
        [symbol],
        [name],
        SUM(CAST([volume] AS BIGINT)) AS [volume],
       	[type],
		SUM(CAST([debtor] AS BIGINT)) AS [debtor],
		SUM(CAST([creditor] AS BIGINT)) AS [creditor],
        [portfolio],
        [broker],
        portfolio_id,
		broker_id
    FROM CombinedTrades
    GROUP BY
        [date],
        [symbol],
        [name],
        [type],
        [portfolio],
        [broker],
        [portfolio_id],
		[broker_id]
)
SELECT
    a.[broker],
	CONCAT(
	    a.[type], N' ',
	    FORMAT(a.[volume], 'N0', 'en-US'), N' ',
	    a.[name], N' با قیمت متوسط ',
	    COALESCE(
	        FORMAT(p.AvgPrice, 'N0', 'en-US') + N' ریال',
	        N'نامشخص'
	    )
	) AS [description],
    CASE a.[type]
        WHEN N'خرید' THEN 'BUY'
        WHEN N'فروش' THEN 'SELL'
    END AS [type],
	a.[date],
    a.[volume],
	a.[debtor],
    a.[creditor],
    a.[portfolio],
    REPLACE(REPLACE(a.[symbol], 'ی', 'ي'), 'ک', 'ك') AS [symbol],
    a.portfolio_id,
	a.broker_id

FROM AggregatedTrades AS a
CROSS APPLY (VALUES (
    CONVERT(decimal(38, 0), ROUND(
        (
            CONVERT(decimal(28, 6), COALESCE(a.[debtor], 0))
            + CONVERT(decimal(28, 6), COALESCE(a.[creditor], 0))
        ) / NULLIF(a.[volume], 0),
        0
    ))
)) AS p(AvgPrice)
WHERE
	a.[type] IN (N'فروش' , N'خرید') AND
	LEFT(a.[symbol], 1) NOT IN (N'ض', N'ط')
ORDER BY
    a.[date],
    a.[portfolio],
    a.[broker];
