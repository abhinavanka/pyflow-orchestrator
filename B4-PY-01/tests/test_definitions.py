import pytest
from pydantic import ValidationError

from pyflow.definitions import DAGDefinition, build_dag


def test_valid_cron_schedule():
    definition = DAGDefinition(
        dag_id="scheduled_dag",
        tasks=[{"task_id": "task1", "operation": "echo"}],
        schedule="*/5 * * * *",
    )

    dag = build_dag(definition)

    assert dag.schedule == "*/5 * * * *"


def test_invalid_cron_schedule():
    with pytest.raises(ValidationError):
        DAGDefinition(
            dag_id="invalid_dag",
            tasks=[{"task_id": "task1", "operation": "echo"}],
            schedule="not-a-cron-expression",
        )


def test_schedule_is_optional():
    definition = DAGDefinition(
        dag_id="manual_dag",
        tasks=[{"task_id": "task1", "operation": "echo"}],
    )

    dag = build_dag(definition)

    assert dag.schedule is None