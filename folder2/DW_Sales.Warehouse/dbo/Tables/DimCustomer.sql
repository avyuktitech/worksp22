CREATE TABLE [dbo].[DimCustomer] (
    [CustomerKey]  INT           NOT NULL,
    [CustomerCode] VARCHAR (10)  NOT NULL,
    [CustomerName] VARCHAR (100) NOT NULL,
    [City]         VARCHAR (50)  NOT NULL,
    [Country]      VARCHAR (50)  NOT NULL,
    [Segment]      VARCHAR (20)  NOT NULL
);


GO

ALTER TABLE [dbo].[DimCustomer]
    ADD CONSTRAINT [PK_DimCustomer] PRIMARY KEY NONCLUSTERED ([CustomerKey] ASC) NOT ENFORCED;


GO