CREATE TABLE [mpcommon].[DimDate] (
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