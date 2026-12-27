CREATE TABLE [dbo].[DimProduct] (
    [ProductKey]  INT             NOT NULL,
    [ProductCode] VARCHAR (10)    NOT NULL,
    [ProductName] VARCHAR (100)   NOT NULL,
    [Category]    VARCHAR (50)    NOT NULL,
    [UnitPrice]   DECIMAL (10, 2) NOT NULL
);


GO

ALTER TABLE [dbo].[DimProduct]
    ADD CONSTRAINT [PK_DimProduct] PRIMARY KEY NONCLUSTERED ([ProductKey] ASC) NOT ENFORCED;


GO