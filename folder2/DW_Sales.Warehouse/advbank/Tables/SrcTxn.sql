CREATE TABLE [advbank].[SrcTxn] (
    [TxnID]       INT             NOT NULL,
    [TxnDate]     DATE            NOT NULL,
    [AccountNo]   VARCHAR (12)    NOT NULL,
    [TxnTypeName] VARCHAR (20)    NOT NULL,
    [Amount]      DECIMAL (14, 2) NOT NULL
);


GO