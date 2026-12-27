CREATE TABLE [bank].[etl_log] (
    [log_time]    DATETIME2 (6) NOT NULL,
    [proc_name]   VARCHAR (100) NOT NULL,
    [load_date]   DATE          NULL,
    [rows_closed] INT           NULL,
    [rows_added]  INT           NULL
);


GO