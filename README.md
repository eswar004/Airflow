# Airflow Tutorial: From Basic DAGs to Advanced Scheduling

This project is a hands-on Apache Airflow learning repository that I built to move from basic DAG creation to practical workflow patterns used in real data engineering pipelines.

## What I Built

I implemented 12 tutorial DAGs in `dags/`, each focused on one core Airflow concept.

1. `dags/1_first_dag.py`
- Built a basic DAG with 3 Python tasks and linear dependencies.
- Significance: establishes DAG structure, task definition, and orchestration flow.

2. `dags/2_dag_versioning.py`
- Extended the first DAG by adding a new downstream task.
- Significance: demonstrates safe DAG evolution/versioning without rebuilding from scratch.

3. `dags/3_operators.py`
- Mixed Python and Bash task decorators in one workflow.
- Significance: shows how Airflow orchestrates heterogeneous task types.

4. `dags/4_XOMCs_auto.py`
- Used TaskFlow return values for automatic XCom passing.
- Significance: simplest pattern for passing data between tasks.

5. `dags/5_XOMCs_kwargs.py`
- Used explicit `xcom_push` and `xcom_pull` with custom keys.
- Significance: gives fine-grained control over inter-task communication.

6. `dags/6_parallel_tasks.py`
- Implemented fan-out/fan-in pattern: one extract task -> three parallel transform tasks -> one load task.
- Significance: models scalable ETL parallelism and downstream aggregation.

7. `dags/7_conditional_branches.py`
- Added runtime branching with `@task.branch` (`load_task` vs `no_load_task`).
- Significance: introduces decision-based execution paths for real-world conditional processing.

8. `dags/8_schedule_presets.py`
- Added daily schedule preset with timezone-aware `start_date` and `catchup=True`.
- Significance: demonstrates recurring orchestration and historical backfill behavior.

9. `dags/9_schedule_CRON.py`
- Configured `CronTriggerTimetable` (`0 9 * * 1-5`) for weekday 9:00 AM runs.
- Significance: enables business-calendar aligned scheduling.

10. `dags/10_schedule_Delta.py`
- Configured `DeltaTriggerTimetable(duration(days=5))`.
- Significance: shows interval-based scheduling independent of calendar expressions.

11. `dags/11_incremental_load.py`
- Built data-interval-aware incremental load using `CronDataIntervalTimetable`.
- Used `data_interval_start` and `data_interval_end` in Python and Bash tasks.
- Significance: core pattern for partitioned/incremental ingestion.

12. `dags/12_special_schedules.py`
- Used `EventsTimetable` to run only on specific dates.
- Significance: supports event/date-driven workloads (holidays, month-end, planned cutovers).

## Why This Project Is Significant

- Shows a clear learning progression from DAG basics to advanced timetables.
- Covers key production concepts: parallelism, branching, XCom patterns, and incremental windows.
- Uses modern Airflow APIs (`airflow.sdk`, TaskFlow decorators, timetable classes).
- Runs in a realistic local environment with CeleryExecutor, Redis, and PostgreSQL.

## Environment and Stack

- Apache Airflow 3.1.x
- Docker Compose deployment (`docker-compose.yaml`)
- CeleryExecutor architecture
- PostgreSQL metadata database
- Redis message broker
- Python 3.12+

## How to Run

1. Start services:
```bash
docker compose up
```

2. Open Airflow UI:
- URL: `http://localhost:8080`
- Default username: `airflow`
- Default password: `airflow`

3. In the UI:
- Enable a DAG
- Trigger manually, or wait for scheduled runs
- Inspect Graph, Grid, and Task Instance logs

## Repository Structure

- `dags/`: all tutorial DAGs
- `config/`: Airflow configuration volume
- `logs/`: task and scheduler logs
- `plugins/`: custom plugin volume (currently optional)
- `docker-compose.yaml`: local Airflow cluster definition
- `pyproject.toml`: Python project metadata/dependencies
- `README.md`: project documentation

## Learning Outcomes

By completing this project, I practiced:
- DAG authoring and dependency management
- TaskFlow API patterns
- XCom auto and manual usage
- Parallel ETL and aggregation
- Conditional branching logic
- Multiple scheduling strategies (preset, cron, delta, event-based)
- Incremental/data-interval processing

## Notes

- Several DAGs use fixed demonstration dates in January-February 2026 to illustrate scheduling and catchup behavior.
- The Docker Compose setup is for local learning/development, not production hardening.
