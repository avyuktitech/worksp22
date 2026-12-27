CREATE TABLE [bank].[DimAccount] (
    [AccountKey]  INT          NOT NULL,
    [AccountID]   VARCHAR (10) NOT NULL,
    [AccountType] VARCHAR (20) NULL
);


GO

ALTER TABLE [bank].[DimAccount]
    ADD CONSTRAINT [PK_bank_DimAccount] PRIMARY KEY NONCLUSTERED ([AccountKey] ASC) NOT ENFORCED;


GO