CREATE TABLE [advhr].[BonusPolicy] (
    [PolicyVersion] INT            NOT NULL,
    [Rating]        INT            NOT NULL,
    [BonusPct]      DECIMAL (5, 2) NOT NULL,
    [ValidFrom]     DATE           NOT NULL,
    [ValidTo]       DATE           NOT NULL
);


GO