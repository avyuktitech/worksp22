CREATE TABLE [advhr].[BonusRun] (
    [RunID]            INT             NOT NULL,
    [ReviewYear]       INT             NOT NULL,
    [EmpKey]           INT             NOT NULL,
    [PolicyVersion]    INT             NOT NULL,
    [Rating]           INT             NOT NULL,
    [BaseSalary]       DECIMAL (12, 2) NOT NULL,
    [BonusPct]         DECIMAL (5, 2)  NOT NULL,
    [DeptMultiplier]   DECIMAL (4, 2)  NOT NULL,
    [AttendanceFactor] DECIMAL (3, 2)  NOT NULL,
    [RawBonus]         DECIMAL (14, 2) NOT NULL,
    [CapApplied]       BIT             NOT NULL,
    [Allocated]        DECIMAL (14, 2) NOT NULL,
    [RemainderFrac]    DECIMAL (18, 6) NOT NULL,
    [FinalBonus]       DECIMAL (14, 2) NOT NULL
);


GO