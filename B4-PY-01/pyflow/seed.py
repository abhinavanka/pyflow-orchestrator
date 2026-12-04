"""Load the example workflows from the examples/ folder into the database.

Used for demos and the hosted deployment: set PYFLOW_SEED_EXAMPLES=1 and the example
workflows are added on startup (workflows that already exist are left alone). Each
newly added workflow without a schedule also gets one run, so the console is not empty.
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path

from pyflow import runner
from pyflow.db import DagRecord, get_session_factory
from pyflow.definitions import DAGDefinition, build_dag

log = logging.getLogger(__name__)


def seed_examples(folder: str | Path | None = None, launch_runs: bool = True) -> int:
    """Add the example workflows. Returns how many were new. Call from a running event loop."""
    folder = Path(folder or os.getenv("PYFLOW_EXAMPLES_DIR", "examples"))
    if not folder.is_dir():
        return 0

    added = 0
    with get_session_factory()() as session:
        for path in sorted(folder.glob("*.json")):
            try:
                definition = DAGDefinition(**json.loads(path.read_text(encoding="utf-8")))
                build_dag(definition)
            except Exception:
                log.exception("Skipping invalid example workflow %s", path.name)
                continue

            if session.get(DagRecord, definition.dag_id) is not None:
                continue

            session.add(
                DagRecord(
                    dag_id=definition.dag_id,
                    description=definition.description,
                    definition=definition.model_dump(),
                )
            )
            session.commit()
            added += 1

            if launch_runs and not definition.schedule:
                run = runner.create_run(session, definition.dag_id, definition.model_dump())
                runner.launch(run.run_id, definition.model_dump())
    return added
