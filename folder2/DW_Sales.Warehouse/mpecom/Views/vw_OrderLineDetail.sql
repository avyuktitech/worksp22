-- A flat view for analysts (revenue measure defined ONCE: returned lines count as 0 revenue).
CREATE   VIEW mpecom.vw_OrderLineDetail
AS
SELECT f.OrderID, f.LineNumber, d.FullDate AS OrderDate, d.YearNumber, d.MonthNumber, d.MonthName,
       c.CustomerID, c.FullName, c.City,
       p.SKU, p.ProductName, p.Category,
       f.Qty, f.UnitPrice, f.DiscountPct, f.NetAmount, f.IsReturned,
       CASE WHEN f.IsReturned = 1 THEN CAST(0 AS decimal(12,2)) ELSE f.NetAmount END AS RealisedRevenue
FROM mpecom.FactOrderLine AS f
JOIN mpcommon.DimDate     AS d ON d.DateKey     = f.DateKey
JOIN mpecom.DimCustomer   AS c ON c.CustomerKey = f.CustomerKey
JOIN mpecom.DimProduct    AS p ON p.ProductKey  = f.ProductKey;

GO