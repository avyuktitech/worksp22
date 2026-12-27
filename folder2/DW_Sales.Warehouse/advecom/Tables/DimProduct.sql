CREATE TABLE [advecom].[DimProduct] (
    [ProductKey]  INT             NOT NULL,
    [SKU]         VARCHAR (10)    NOT NULL,
    [ProductName] VARCHAR (100)   NOT NULL,
    [Category]    VARCHAR (50)    NOT NULL,
    [ListPrice]   DECIMAL (10, 2) NOT NULL
);


GO