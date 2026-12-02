CREATE OR REFRESH STREAMING TABLE customer_current;
CREATE FLOW customer_type1 AS AUTO CDC INTO customer_current
FROM STREAM(customer_events)
KEYS (customer_id)
SEQUENCE BY STRUCT(event_at, event_id)
COLUMNS * EXCEPT (event_at, event_id)
STORED AS SCD TYPE 1;

CREATE OR REFRESH STREAMING TABLE customer_history_all;
CREATE FLOW customer_type2_all AS AUTO CDC INTO customer_history_all
FROM STREAM(customer_events)
KEYS (customer_id)
SEQUENCE BY STRUCT(event_at, event_id)
COLUMNS * EXCEPT (event_at, event_id)
STORED AS SCD TYPE 2;

CREATE OR REFRESH STREAMING TABLE customer_history_selective;
CREATE FLOW customer_type2_selective AS AUTO CDC INTO customer_history_selective
FROM STREAM(customer_events)
KEYS (customer_id)
SEQUENCE BY STRUCT(event_at, event_id)
COLUMNS * EXCEPT (event_at, event_id)
STORED AS SCD TYPE 2
TRACK HISTORY ON * EXCEPT (login_date_time);

CREATE OR REFRESH STREAMING TABLE customer_history_no_login;
CREATE FLOW customer_type2_no_login AS AUTO CDC INTO customer_history_no_login
FROM STREAM(customer_events)
KEYS (customer_id)
SEQUENCE BY STRUCT(event_at, event_id)
COLUMNS * EXCEPT (event_at, event_id, login_date_time)
STORED AS SCD TYPE 2;
