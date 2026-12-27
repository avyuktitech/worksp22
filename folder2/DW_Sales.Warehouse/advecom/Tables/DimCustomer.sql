CREATE TABLE [advecom].[DimCustomer] (
    [CustomerKey] INT           NOT NULL,
    [CustomerID]  VARCHAR (10)  NOT NULL,
    [FullName]    VARCHAR (100) NOT NULL,
    [City]        VARCHAR (50)  NOT NULL,
    [SignupDate]  DATE          NOT NULL
);


GO