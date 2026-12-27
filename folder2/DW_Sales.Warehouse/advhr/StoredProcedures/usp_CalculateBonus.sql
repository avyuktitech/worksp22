CREATE   PROCEDURE advhr.usp_CalculateBonus
    @ReviewYear int,
    @PoolBudget decimal(14,2) = NULL          -- NULL = no pool constraint
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @Cap      decimal(12,2) = 15000.00;       -- individual cap
    DECLARE @AttFloor decimal(5,2)  = 92.00;          -- attendance rule
    DECLARE @AsOf     date = CAST(CAST(@ReviewYear AS varchar(4)) + '-12-31' AS date);   -- policy lookup date
    DECLARE @RunID int, @TotalRaw decimal(14,2), @Factor decimal(18,10), @Target decimal(14,2);
    DECLARE @Alloc decimal(14,2), @LeftCents int, @Rows int, @Final decimal(14,2);
    DECLARE @Start datetime2(6) = SYSDATETIME();
    DECLARE @Err varchar(500);

    BEGIN TRY
        BEGIN TRANSACTION;

        -- 1) New versioned run.
        SELECT @RunID = ISNULL(MAX(RunID), 0) + 1 FROM advhr.BonusRunHeader;

        -- 2) Entitlement per employee (inner query = uncapped, outer = cap + reason flag).
        INSERT INTO advhr.BonusRun
            (RunID, ReviewYear, EmpKey, PolicyVersion, Rating, BaseSalary, BonusPct, DeptMultiplier,
             AttendanceFactor, RawBonus, CapApplied, Allocated, RemainderFrac, FinalBonus)
        SELECT @RunID, @ReviewYear, x.EmpKey, x.PolicyVersion, x.Rating, x.BaseSalary, x.BonusPct, x.BonusMultiplier,
               x.AttendanceFactor,
               CASE WHEN x.Uncapped > @Cap THEN @Cap ELSE x.Uncapped END,
               CASE WHEN x.Uncapped > @Cap THEN 1 ELSE 0 END,
               0, 0, 0
        FROM (
            SELECT e.EmpKey, p.PolicyVersion, r.Rating, e.BaseSalary, p.BonusPct, dp.BonusMultiplier,
                   CAST(CASE WHEN r.AttendancePct < @AttFloor THEN 0.50 ELSE 1.00 END AS decimal(3,2)) AS AttendanceFactor,
                   CAST(e.BaseSalary * p.BonusPct * dp.BonusMultiplier
                        * (CASE WHEN r.AttendancePct < @AttFloor THEN 0.50 ELSE 1.00 END) AS decimal(14,2)) AS Uncapped
            FROM advhr.StgRating     AS r
            JOIN advhr.DimEmployee   AS e  ON e.EmpID    = r.EmpID
            JOIN advhr.DimDepartment AS dp ON dp.DeptKey = e.DeptKey
            JOIN advhr.BonusPolicy   AS p  ON p.Rating   = r.Rating
                                          AND @AsOf BETWEEN p.ValidFrom AND p.ValidTo    -- effective-dated policy
            WHERE r.ReviewYear = @ReviewYear
        ) AS x;

        -- 3) Scale factor.
        SELECT @TotalRaw = ISNULL(SUM(RawBonus), 0) FROM advhr.BonusRun WHERE RunID = @RunID;
        SET @Factor = CASE WHEN @PoolBudget IS NULL OR @TotalRaw = 0 OR @TotalRaw <= @PoolBudget
                           THEN 1
                           ELSE CAST(@PoolBudget / @TotalRaw AS decimal(18,10)) END;

        -- 4) Floor to cents and remember the fraction that was dropped.
        UPDATE advhr.BonusRun
        SET Allocated     = CAST(FLOOR(RawBonus * @Factor * 100) / 100 AS decimal(14,2)),
            RemainderFrac = CAST(RawBonus * @Factor * 100 - FLOOR(RawBonus * @Factor * 100) AS decimal(18,6))
        WHERE RunID = @RunID;

        -- 5) Largest-remainder distribution of the leftover cents.
        SET @Target = CAST(@TotalRaw * @Factor AS decimal(14,2));
        SELECT @Alloc = ISNULL(SUM(Allocated), 0) FROM advhr.BonusRun WHERE RunID = @RunID;
        SET @LeftCents = CAST(ROUND((@Target - @Alloc) * 100, 0) AS int);

        UPDATE advhr.BonusRun SET FinalBonus = Allocated WHERE RunID = @RunID;

        UPDATE advhr.BonusRun
        SET FinalBonus = Allocated + 0.01
        WHERE RunID = @RunID
          AND EmpKey IN (
                SELECT q.EmpKey
                FROM (SELECT EmpKey, ROW_NUMBER() OVER (ORDER BY RemainderFrac DESC, EmpKey) AS rn
                      FROM advhr.BonusRun WHERE RunID = @RunID) AS q
                WHERE q.rn <= @LeftCents
              );

        -- 6) Header + audit.
        SELECT @Final = ISNULL(SUM(FinalBonus), 0), @Rows = COUNT(*) FROM advhr.BonusRun WHERE RunID = @RunID;

        INSERT INTO advhr.BonusRunHeader
            (RunID, ReviewYear, PoolBudget, ScaleFactor, TotalRaw, TotalFinal, Status, CreatedAt, ApprovedBy, ApprovedAt)
        SELECT @RunID, @ReviewYear, @PoolBudget, @Factor, @TotalRaw, @Final, 'Pending', SYSDATETIME(), NULL, NULL;

        COMMIT TRANSACTION;
        EXEC advcommon.usp_LogEtl 'advhr.usp_CalculateBonus', 'Success', @Rows, 0, 'OK', @Start;

        SELECT @RunID AS RunID, @ReviewYear AS ReviewYear, @PoolBudget AS PoolBudget, @Factor AS ScaleFactor,
               @TotalRaw AS TotalRaw, @Final AS TotalFinal, @LeftCents AS CentsRedistributed;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        SET @Err = LEFT(CAST(ERROR_MESSAGE() AS varchar(4000)), 500);
        EXEC advcommon.usp_LogEtl 'advhr.usp_CalculateBonus', 'Failed', 0, 0, @Err, @Start;
        THROW;
    END CATCH
END;

GO