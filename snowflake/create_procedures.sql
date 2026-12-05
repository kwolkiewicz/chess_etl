
use inzynierka;
CREATE SCHEMA IF NOT EXISTS PROCEDURES_TASKS;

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


------------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE INZYNIERKA.procedures_tasks.PROC_TWIC()
RETURNS VARCHAR
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python', 'pandas', 'pyarrow')
HANDLER = 'process_twic.main'
IMPORTS = ('@INZYNIERKA.procedures_tasks.python_code/process_twic.py',
'@INZYNIERKA.PROCEDURES_TASKS.python_code/find_eco.py'
);


CREATE OR REPLACE TASK INZYNIERKA.procedures_tasks.TASK_twic
    SCHEDULE = 'USING CRON 0 0 2 * * UTC'
AS
    CALL INZYNIERKA.procedures_tasks.PROC_twic();
ALTER TASK INZYNIERKA.PROCEDURES_TASKS.TASK_twic RESUME;

-----------------------------------------------------------------
CREATE OR REPLACE PROCEDURE INZYNIERKA.procedures_tasks.PROC_LICHESS()
RETURNS VARCHAR
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python', 'pandas', 'pyarrow','zstandard', 'psutil')
HANDLER = 'process_lichess.main'
IMPORTS = ('@INZYNIERKA.procedures_tasks.python_code/process_lichess.py',
'@INZYNIERKA.PROCEDURES_TASKS.python_code/find_eco.py'
);



CREATE OR REPLACE TASK INZYNIERKA.procedures_tasks.TASK_lichess
    SCHEDULE = 'USING CRON 0 0 2 * * UTC'
    USER_TASK_TIMEOUT_MS = 172800000
AS
    CALL INZYNIERKA.procedures_tasks.PROC_lichess();
ALTER TASK INZYNIERKA.PROCEDURES_TASKS.TASK_lichess RESUME;



