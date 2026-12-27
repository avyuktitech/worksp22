-- A reporting view over the approved run per year.
CREATE   VIEW advhr.vw_ApprovedBonus
AS
SELECT h.ReviewYear, h.RunID, e.EmpID, e.FullName, dp.DeptName, e.Grade, e.BaseSalary,
       b.Rating, b.BonusPct, b.DeptMultiplier, b.AttendanceFactor, b.CapApplied, b.FinalBonus
FROM advhr.BonusRunHeader AS h
JOIN advhr.BonusRun       AS b  ON b.RunID = h.RunID
JOIN advhr.DimEmployee    AS e  ON e.EmpKey = b.EmpKey
JOIN advhr.DimDepartment  AS dp ON dp.DeptKey = e.DeptKey
WHERE h.Status = 'Approved';

GO