CREATE TABLE [advbank].[DimCustomer] (
    [CustomerKey]   INT           NOT NULL,
    [CustomerID]    VARCHAR (10)  NOT NULL,
    [FullName]      VARCHAR (100) NOT NULL,
    [Segment]       VARCHAR (20)  NOT NULL,
    [KYCRisk]       VARCHAR (10)  NOT NULL,
    [EffectiveFrom] DATE          NOT NULL,
    [EffectiveTo]   DATE          NOT NULL,
    [IsCurrent]     BIT           NOT NULL
);


GO