CREATE TABLE [advhr].[DimEmployee] (
    [EmpKey]     INT             NOT NULL,
    [EmpID]      VARCHAR (10)    NOT NULL,
    [FullName]   VARCHAR (100)   NOT NULL,
    [DeptKey]    INT             NOT NULL,
    [Grade]      VARCHAR (5)     NOT NULL,
    [HireDate]   DATE            NOT NULL,
    [BaseSalary] DECIMAL (12, 2) NOT NULL
);


GO