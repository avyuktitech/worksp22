CREATE TABLE [advecom].[DailySales] (
    [FullDate]       DATE            NOT NULL,
    [orders]         INT             NULL,
    [revenue]        DECIMAL (38, 2) NULL,
    [revenue_7d_avg] DECIMAL (18, 2) NULL
);


GO