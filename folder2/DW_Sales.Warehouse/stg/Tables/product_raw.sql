CREATE TABLE [stg].[product_raw] (
    [ProductID]   VARCHAR (10)    NOT NULL,
    [ProductName] VARCHAR (100)   NOT NULL,
    [Category]    VARCHAR (30)    NULL,
    [SubCategory] VARCHAR (30)    NULL,
    [UnitPrice]   DECIMAL (10, 2) NULL
);


GO