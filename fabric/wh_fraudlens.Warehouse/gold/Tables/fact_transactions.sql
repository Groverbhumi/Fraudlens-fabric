CREATE TABLE [gold].[fact_transactions] (
    [trans_num]    VARCHAR (8000) NULL,
    [date_key]     INT            NULL,
    [card_key]     INT            NULL,
    [merchant_key] INT            NULL,
    [category_key] INT            NULL,
    [location_key] INT            NULL,
    [trans_ts]     DATETIME2 (6)  NULL,
    [trans_hour]   INT            NULL,
    [is_night]     INT            NULL,
    [amt]          FLOAT (53)     NULL,
    [amount_band]  VARCHAR (8000) NULL,
    [is_fraud]     INT            NULL,
    [age]          INT            NULL,
    [age_band]     VARCHAR (8000) NULL,
    [distance_km]  FLOAT (53)     NULL,
    [merch_lat]    FLOAT (53)     NULL,
    [merch_long]   FLOAT (53)     NULL
);


GO