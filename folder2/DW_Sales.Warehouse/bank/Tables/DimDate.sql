CREATE TABLE [bank].[DimDate] (
    [DateKey]       INT          NOT NULL,
    [FullDate]      DATE         NOT NULL,
    [MonthNumber]   INT          NOT NULL,
    [MonthName]     VARCHAR (10) NOT NULL,
    [QuarterNumber] INT          NOT NULL,
    [YearNumber]    INT          NOT NULL,
    [IsMonthEnd]    BIT          NOT NULL
);


GO

ALTER TABLE [bank].[DimDate]
    ADD CONSTRAINT [PK_bank_DimDate] PRIMARY KEY NONCLUSTERED ([DateKey] ASC) NOT ENFORCED;


GO