CREATE TABLE [advecom].[FactOrderLine] (
    [LineID]      INT             NOT NULL,
    [OrderID]     INT             NOT NULL,
    [DateKey]     INT             NOT NULL,
    [CustomerKey] INT             NOT NULL,
    [ProductKey]  INT             NOT NULL,
    [Qty]         INT             NOT NULL,
    [UnitPrice]   DECIMAL (10, 2) NOT NULL,
    [DiscountPct] DECIMAL (5, 2)  NOT NULL,
    [NetAmount]   DECIMAL (12, 2) NOT NULL,
    [IsReturned]  BIT             NOT NULL
);


GO

CREATE STATISTICS [st_advecom_fact_customer]
    ON [advecom].[FactOrderLine]([CustomerKey]);


GO