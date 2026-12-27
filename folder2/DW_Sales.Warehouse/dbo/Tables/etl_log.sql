CREATE TABLE [dbo].[etl_log] (
    [log_time]    DATETIME2 (6) NOT NULL,
    [proc_name]   VARCHAR (100) NOT NULL,
    [rows_loaded] INT           NULL,
    [message]     VARCHAR (200) NULL
);


GO