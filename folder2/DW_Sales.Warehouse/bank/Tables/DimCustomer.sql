CREATE TABLE [bank].[DimCustomer] (
    [CustomerKey]   INT           NOT NULL,
    [CustomerID]    VARCHAR (10)  NOT NULL,
    [CustomerName]  VARCHAR (100) NOT NULL,
    [Segment]       VARCHAR (20)  NOT NULL,
    [BranchCode]    VARCHAR (10)  NOT NULL,
    [BranchName]    VARCHAR (50)  NULL,
    [EffectiveFrom] DATE          NOT NULL,
    [EffectiveTo]   DATE          NOT NULL,
    [IsCurrent]     BIT           NOT NULL
);


GO

ALTER TABLE [bank].[DimCustomer]
    ADD CONSTRAINT [PK_bank_DimCustomer] PRIMARY KEY NONCLUSTERED ([CustomerKey] ASC) NOT ENFORCED;


GO