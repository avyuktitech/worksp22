CREATE TABLE [advcommon].[DimDate] (
    [DateKey]       INT          NOT NULL,
    [FullDate]      DATE         NOT NULL,
    [MonthNumber]   SMALLINT     NOT NULL,
    [MonthName]     VARCHAR (20) NOT NULL,
    [QuarterNumber] SMALLINT     NOT NULL,
    [YearNumber]    SMALLINT     NOT NULL,
    [DayName]       VARCHAR (20) NOT NULL
);


GO