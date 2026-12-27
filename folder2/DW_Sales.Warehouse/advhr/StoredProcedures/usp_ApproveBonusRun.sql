CREATE   PROCEDURE advhr.usp_ApproveBonusRun
    @RunID      int,
    @ApprovedBy varchar(100)
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @Status varchar(20);
    DECLARE @Year   int;

    SELECT @Status = Status, @Year = ReviewYear FROM advhr.BonusRunHeader WHERE RunID = @RunID;

    IF @Status IS NULL
        THROW 50001, 'Bonus run not found.', 1;
    IF @Status <> 'Pending'
        THROW 50002, 'Only a Pending run can be approved.', 1;
    IF EXISTS (SELECT 1 FROM advhr.BonusRunHeader WHERE ReviewYear = @Year AND Status = 'Approved')
        THROW 50003, 'An approved run already exists for this review year.', 1;

    UPDATE advhr.BonusRunHeader
    SET Status = 'Approved', ApprovedBy = @ApprovedBy, ApprovedAt = SYSDATETIME()
    WHERE RunID = @RunID;

    UPDATE advhr.BonusRunHeader
    SET Status = 'Superseded'
    WHERE ReviewYear = @Year AND RunID <> @RunID AND Status = 'Pending';
END;

GO