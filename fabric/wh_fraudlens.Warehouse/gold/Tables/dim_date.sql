CREATE TABLE [gold].[dim_date] (
    [date_key]     INT            NULL,
    [date]         DATE           NULL,
    [year]         INT            NULL,
    [quarter]      INT            NULL,
    [month_number] INT            NULL,
    [month_name]   VARCHAR (8000) NULL,
    [week_of_year] INT            NULL,
    [day_name]     VARCHAR (8000) NULL,
    [day_of_week]  INT            NULL,
    [is_weekend]   INT            NULL
);


GO