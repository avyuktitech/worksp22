-- Segment view: who transacts how much?
CREATE   VIEW mpbank.vw_SegmentSummary
AS
SELECT c.Segment,
       COUNT(DISTINCT c.CustomerKey) AS customers,
       COUNT(*)                      AS txns,
       SUM(f.SignedAmount)           AS net_flow,
       AVG(f.Amount)                 AS avg_txn_amount
FROM mpbank.FactTransaction AS f
JOIN mpbank.DimAccount  AS a ON a.AccountKey  = f.AccountKey
JOIN mpbank.DimCustomer AS c ON c.CustomerKey = a.CustomerKey
GROUP BY c.Segment;

GO