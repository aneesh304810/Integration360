# Pull mode

The service pulls on its own: `integration360 pull --since-minutes 30` reads the
Airflow REST API (runs, task instances, and for a failed task the one error line
from the tail of its log) and the dbt artifacts directory (every
`<dag_id>/target/run_results.json` newer than the last pull). The scheduler in
`integration360 serve` does the same every `I360_OBSERVE_EVERY_S` seconds.

Set `AIRFLOW_API_URL` (with a user and password, or a token) and
`I360_DBT_ARTIFACTS` (a read-only mount of the dbt docs or artifacts volume).
With neither set the service runs in push mode only: the callbacks in
`integration/airflow`, the post-run script in `integration/dbt`, and the event
listener fed by the log forwarder.

Push, pull and the listener leave identical rows, keyed the same way, so any
combination is safe and a late duplicate never double-counts.
