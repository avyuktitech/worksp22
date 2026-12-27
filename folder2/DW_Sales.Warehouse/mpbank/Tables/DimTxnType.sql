CREATE TABLE [mpbank].[DimTxnType] (
    [TxnTypeKey]  INT          NOT NULL,
    [TxnTypeName] VARCHAR (20) NOT NULL,
    [Direction]   SMALLINT     NOT NULL
);


GO