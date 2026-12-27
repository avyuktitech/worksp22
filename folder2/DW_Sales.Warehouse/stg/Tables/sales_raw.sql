CREATE TABLE [stg].[sales_raw] (
    [OrderID]    VARCHAR (12)    NOT NULL,
    [OrderLine]  INT             NOT NULL,
    [OrderDate]  DATE            NOT NULL,
    [CustomerID] VARCHAR (10)    NOT NULL,
    [ProductID]  VARCHAR (10)    NOT NULL,
    [Quantity]   INT             NOT NULL,
    [UnitPrice]  DECIMAL (10, 2) NOT NULL,
    [Discount]   DECIMAL (10, 2) NOT NULL
);


GO