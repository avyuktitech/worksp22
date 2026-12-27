CREATE TABLE [dbo].[SalesSummaryMonthly] (
    [YearNumber]  INT             NOT NULL,
    [MonthNumber] INT             NOT NULL,
    [Category]    VARCHAR (30)    NULL,
    [Units]       INT             NULL,
    [SalesAmount] DECIMAL (38, 2) NULL
);


GO