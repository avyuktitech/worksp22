CREATE TABLE [advbank].[AccountMonthEnd] (
    [AccountKey]      INT             NOT NULL,
    [YearNumber]      SMALLINT        NOT NULL,
    [MonthNumber]     SMALLINT        NOT NULL,
    [net_flow]        DECIMAL (38, 2) NULL,
    [closing_balance] DECIMAL (38, 2) NULL
);


GO