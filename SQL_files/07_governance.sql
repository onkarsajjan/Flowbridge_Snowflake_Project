/* ============================================================================
   FILE  : 07_governance.sql
   USAGE : Email notifications and pipeline health alert (DEV).
   RUN AS: ACCOUNTADMIN
   NEEDS : 05_gold.sql
   COST  : A running alert wakes the warehouse every 5 minutes.
           Run 11_suspend_all.sql after your demo.
   ============================================================================ */

USE ROLE ACCOUNTADMIN;
USE DATABASE flowbridge_dev_db;
USE WAREHOUSE flowbridge_pipeline_wh;


------------------------------ Email Integration ------------------------------
-- Usage : lets Snowflake send emails

CREATE NOTIFICATION INTEGRATION IF NOT EXISTS email_notification_int
    TYPE    = EMAIL
    ENABLED = TRUE
    COMMENT = 'Email notification integration for pipeline health alerts';

-- Replace ONKAR267 with your Snowflake user name, then click the email link
SELECT SYSTEM$START_USER_EMAIL_VERIFICATION('ONKAR267');

-- Test mail (every address must belong to a verified user in this account)
CALL SYSTEM$SEND_EMAIL(
    'email_notification_int',
    'omsajjanshetty@gmail.com, osajjanshetty88@gmail.com',
    'Flowbridge Project - Snowflake',
    'Testing Purpose'
);


------------------------------- Pipeline Alert --------------------------------
-- Usage : email when a file load, task or dynamic table refresh fails

CREATE OR REPLACE ALERT flowbridge_dev_db.bronze_sch.pipeline_health_alert
    WAREHOUSE = flowbridge_pipeline_wh
    SCHEDULE  = '5 MINUTE'
    IF (EXISTS (
        -- Failed file loads
        SELECT 1
        FROM TABLE(flowbridge_dev_db.information_schema.copy_history(
            TABLE_NAME => 'flowbridge_dev_db.bronze_sch.raw_orders',
            START_TIME => DATEADD(HOUR, -1, CURRENT_TIMESTAMP())
        ))
        WHERE status ILIKE 'load failed'
          AND last_load_time > DATEADD(MINUTE, -5, CURRENT_TIMESTAMP())

        UNION ALL

        -- Failed tasks
        SELECT 1
        FROM TABLE(flowbridge_dev_db.information_schema.task_history(
            SCHEDULED_TIME_RANGE_START => DATEADD(HOUR, -1, CURRENT_TIMESTAMP())
        ))
        WHERE state = 'FAILED'
          AND database_name = 'FLOWBRIDGE_DEV_DB'
          AND completed_time > DATEADD(MINUTE, -5, CURRENT_TIMESTAMP())

        UNION ALL

        -- Failed dynamic table refreshes
        SELECT 1
        FROM TABLE(flowbridge_dev_db.information_schema.dynamic_table_refresh_history(
            ERROR_ONLY => TRUE
        ))
        WHERE schema_name = 'GOLD_SCH'
          AND database_name = 'FLOWBRIDGE_DEV_DB'
          AND state = 'FAILED'
          AND refresh_end_time > DATEADD(MINUTE, -5, CURRENT_TIMESTAMP())
    ))
    THEN CALL SYSTEM$SEND_EMAIL(
        'email_notification_int',
        'osajjanshetty88@gmail.com',
        'Pipeline Alert! - Flowbridge Project!',
        'Something went wrong in the pipeline. Check the Bronze, Silver and Gold layers in Snowsight (Task History, Copy History, Dynamic Tables).'
    );

ALTER ALERT flowbridge_dev_db.bronze_sch.pipeline_health_alert RESUME;


-------------------------------- Verification ---------------------------------
-- Usage : check recent alert runs

SELECT *
FROM TABLE(information_schema.alert_history(
    SCHEDULED_TIME_RANGE_START => DATEADD(HOUR, -1, CURRENT_TIMESTAMP())
))
ORDER BY scheduled_time DESC
LIMIT 10;
