CREATE TABLE [advecom].[CustomerMetrics] (
    [CustomerKey] INT             NOT NULL,
    [first_order] DATE            NULL,
    [last_order]  DATE            NULL,
    [orders]      INT             NULL,
    [revenue]     DECIMAL (38, 2) NULL
);


GO