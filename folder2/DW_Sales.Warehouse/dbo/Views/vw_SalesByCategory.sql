-- ### STEP 2b | Create vw_SalesByCategory (run alone)
CREATE VIEW dbo.vw_SalesByCategory AS
SELECT p.Category,
       p.SubCategory,
       SUM(f.Quantity)    AS Units,
       SUM(f.SalesAmount) AS SalesAmount
FROM dbo.FactSales f
JOIN dbo.DimProduct p ON p.ProductKey = f.ProductKey
GROUP BY p.Category, p.SubCategory;

GO