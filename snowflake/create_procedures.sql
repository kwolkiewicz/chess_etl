use inzynierka
create schema procedures_tasks

CREATE OR REPLACE PROCEDURE INZYNIERKA.procedures_tasks.PROC_POINTS()
RETURNS VARCHAR
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
--PACKAGES = ('snowflake-snowpark-python', 'pandas')
HANDLER = 'process_points.main'
IMPORTS = ('@chess_etl/snowflake/process_points.py'); --/branches/main/


CREATE OR REPLACE TASK INZYNIERKA.procedures_tasks.TASK_Points
    SCHEDULE = 'USING CRON 0 0 2 * * UTC'
AS
    CALL INZYNIERKA.procedures.PROC_POINTS();





--snow://workspace/USER$.PUBLIC."chess_etl"/versions/head/snowflake/process_points.py




-- ALTER TASK INZYNIERKA.PUBLIC.TASK_PROCESS_POINTS RESUME;