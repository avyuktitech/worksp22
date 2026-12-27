CREATE TABLE [mphr].[FactBonus] (
    [EmpKey]            INT             NOT NULL,
    [ReviewYear]        INT             NOT NULL,
    [Rating]            INT             NOT NULL,
    [AttendancePct]     DECIMAL (5, 2)  NOT NULL,
    [BaseSalary]        DECIMAL (12, 2) NOT NULL,
    [BonusPct]          DECIMAL (5, 2)  NOT NULL,
    [DeptMultiplier]    DECIMAL (4, 2)  NOT NULL,
    [AttendancePenalty] BIT             NOT NULL,
    [CapApplied]        BIT             NOT NULL,
    [BonusAmount]       DECIMAL (14, 2) NOT NULL
);


GO