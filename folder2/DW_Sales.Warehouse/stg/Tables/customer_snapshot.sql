CREATE TABLE [stg].[customer_snapshot] (
    [CustomerID]   VARCHAR (10)  NOT NULL,
    [CustomerName] VARCHAR (100) NOT NULL,
    [Segment]      VARCHAR (20)  NOT NULL,
    [BranchCode]   VARCHAR (10)  NOT NULL,
    [BranchName]   VARCHAR (50)  NULL
);


GO