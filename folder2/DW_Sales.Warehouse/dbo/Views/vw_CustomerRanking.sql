-- ### STEP 3b | Create vw_CustomerRanking (run alone)
CREATE VIEW dbo.vw_CustomerRanking AS
SELECT c.CustomerID,
       c.CustomerName,
       c.Region,
       SUM(f.SalesAmount) AS SalesAmount,
       RANK() OVER (ORDER BY SUM(f.SalesAmount) DESC) AS SalesRank
FROM dbo.FactSales f
JOIN dbo.DimCustomer c ON c.CustomerKey = f.CustomerKey
GROUP BY c.CustomerID, c.CustomerName, c.Region;

GO