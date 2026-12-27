CREATE TABLE [advbank].[TxnReject] (
    [TxnID]       INT             NOT NULL,
    [TxnDate]     DATE            NOT NULL,
    [AccountNo]   VARCHAR (12)    NOT NULL,
    [TxnTypeName] VARCHAR (20)    NOT NULL,
    [Amount]      DECIMAL (14, 2) NOT NULL,
    [Reason]      VARCHAR (100)   NOT NULL,
    [RejectedAt]  DATETIME2 (6)   NOT NULL
);


GO