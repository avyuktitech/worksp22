-- A readable view for HR: names and department instead of keys.
CREATE   VIEW mphr.vw_BonusDetail
AS
SELECT b.ReviewYear, e.EmpID, e.FullName, dp.DeptName, e.Grade,
       b.Rating, b.AttendancePct, b.BaseSalary, b.BonusPct, b.DeptMultiplier,
       b.AttendancePenalty, b.CapApplied, b.BonusAmount
FROM mphr.FactBonus      AS b
JOIN mphr.DimEmployee    AS e  ON e.EmpKey   = b.EmpKey
JOIN mphr.DimDepartment  AS dp ON dp.DeptKey = e.DeptKey;

GO