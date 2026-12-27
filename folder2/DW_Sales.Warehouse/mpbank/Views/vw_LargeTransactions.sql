-- Large transactions for compliance review (threshold 4,000).
CREATE   VIEW mpbank.vw_LargeTransactions
AS
SELECT f.TxnID, d.FullDate AS TxnDate, a.AccountNo, c.FullName, c.Segment, t.TxnTypeName, f.Amount
FROM mpbank.FactTransaction AS f
JOIN mpcommon.DimDate       AS d ON d.DateKey    = f.DateKey
JOIN mpbank.DimAccount      AS a ON a.AccountKey = f.AccountKey
JOIN mpbank.DimCustomer     AS c ON c.CustomerKey = a.CustomerKey
JOIN mpbank.DimTxnType      AS t ON t.TxnTypeKey = f.TxnTypeKey
WHERE f.Amount >= 4000;

GO