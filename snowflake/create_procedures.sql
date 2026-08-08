use inzynierka
create schema procedures_tasks

CREATE OR REPLACE PROCEDURE INZYNIERKA.procedures_tasks.PROC_POINTS()
RETURNS VARCHAR
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python', 'pandas')
HANDLER = 'process_points.main'
IMPORTS = ('@INZYNIERKA.procedures_tasks.python_code/process_points.py');


CREATE OR REPLACE TASK INZYNIERKA.procedures_tasks.TASK_Points
    SCHEDULE = 'USING CRON 0 0 2 * * UTC'
AS
    CALL INZYNIERKA.procedures_tasks.PROC_POINTS();
ALTER TASK INZYNIERKA.PROCEDURES_TASKS.TASK_POINTS RESUME;

-- EXECUTE TASK INZYNIERKA.PROCEDURES_TASKS.TASK_POINTS;

