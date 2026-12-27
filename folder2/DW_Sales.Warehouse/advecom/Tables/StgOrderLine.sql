CREATE TABLE [advecom].[StgOrderLine] (
    [LineID]      INT            NOT NULL,
    [OrderID]     INT            NOT NULL,
    [LineNumber]  INT            NOT NULL,
    [OrderDate]   DATE           NOT NULL,
    [CustomerID]  VARCHAR (10)   NOT NULL,
    [SKU]         VARCHAR (10)   NOT NULL,
    [Qty]         INT            NOT NULL,
    [DiscountPct] DECIMAL (5, 2) NOT NULL
);


GO