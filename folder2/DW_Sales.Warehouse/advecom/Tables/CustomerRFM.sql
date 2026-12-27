CREATE TABLE [advecom].[CustomerRFM] (
    [CustomerKey]  INT             NOT NULL,
    [recency_days] INT             NULL,
    [frequency]    INT             NULL,
    [monetary]     DECIMAL (38, 2) NULL,
    [r_score]      BIGINT          NULL,
    [f_score]      BIGINT          NULL,
    [m_score]      BIGINT          NULL
);


GO