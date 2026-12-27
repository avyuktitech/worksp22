CREATE TABLE [dbo].[DimDate] (
    [DateKey]       INT          NOT NULL,
    [FullDate]      DATE         NOT NULL,
    [DayOfMonth]    SMALLINT     NOT NULL,
    [MonthNumber]   SMALLINT     NOT NULL,
    [MonthName]     VARCHAR (20) NOT NULL,
    [QuarterNumber] SMALLINT     NOT NULL,
    [YearNumber]    SMALLINT     NOT NULL,
    [DayName]       VARCHAR (20) NOT NULL,
    [IsWeekend]     BIT          NOT NULL
);


GO

ALTER TABLE [dbo].[DimDate]
    ADD CONSTRAINT [PK_DimDate] PRIMARY KEY NONCLUSTERED ([DateKey] ASC) NOT ENFORCED;


GO