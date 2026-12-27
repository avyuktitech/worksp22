CREATE   PROCEDURE mphr.usp_CalculateBonus
    @ReviewYear int
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @CapAmount          decimal(12,2) = 12000.00;   -- business rule: maximum bonus
    DECLARE @AttendanceFloor    decimal(5,2)  = 92.00;      -- below this the bonus is halved

    BEGIN TRY
        BEGIN TRANSACTION;

        -- Idempotent: recalculating a year replaces that year only.
        DELETE FROM mphr.FactBonus WHERE ReviewYear = @ReviewYear;

        INSERT INTO mphr.FactBonus
            (EmpKey, ReviewYear, Rating, AttendancePct, BaseSalary, BonusPct, DeptMultiplier,
             AttendancePenalty, CapApplied, BonusAmount)
        SELECT x.EmpKey, x.ReviewYear, x.Rating, x.AttendancePct, x.BaseSalary, x.BonusPct, x.BonusMultiplier,
               x.AttendancePenalty,
               CASE WHEN x.Uncapped > @CapAmount THEN 1 ELSE 0 END,
               CASE WHEN x.Uncapped > @CapAmount THEN @CapAmount ELSE x.Uncapped END
        FROM (
            SELECT e.EmpKey, r.ReviewYear, r.Rating, r.AttendancePct, e.BaseSalary, p.BonusPct, dp.BonusMultiplier,
                   CASE WHEN r.AttendancePct < @AttendanceFloor THEN 1 ELSE 0 END AS AttendancePenalty,
                   CAST(e.BaseSalary * p.BonusPct * dp.BonusMultiplier
                        * (CASE WHEN r.AttendancePct < @AttendanceFloor THEN 0.5 ELSE 1.0 END)
                        AS decimal(14,2)) AS Uncapped
            FROM mphr.StgRating     AS r
            JOIN mphr.DimEmployee   AS e  ON e.EmpID   = r.EmpID
            JOIN mphr.DimDepartment AS dp ON dp.DeptKey = e.DeptKey
            JOIN mphr.BonusPolicy   AS p  ON p.Rating  = r.Rating
            WHERE r.ReviewYear = @ReviewYear
        ) AS x;

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH
END;

GO