CREATE TABLE [mpbank].[DimCustomer] (
    [CustomerKey] INT           NOT NULL,
    [CustomerID]  VARCHAR (10)  NOT NULL,
    [FullName]    VARCHAR (100) NOT NULL,
    [City]        VARCHAR (50)  NOT NULL,
    [Segment]     VARCHAR (20)  NOT NULL,
    [OpenDate]    DATE          NOT NULL
);


GO