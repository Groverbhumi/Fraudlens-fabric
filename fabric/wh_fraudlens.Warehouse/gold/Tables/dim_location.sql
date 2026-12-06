CREATE TABLE [gold].[dim_location] (
    [location_key] INT            NULL,
    [city]         VARCHAR (8000) NULL,
    [state]        VARCHAR (8000) NULL,
    [zip]          VARCHAR (8000) NULL,
    [city_pop]     INT            NULL,
    [latitude]     FLOAT (53)     NULL,
    [longitude]    FLOAT (53)     NULL
);


GO