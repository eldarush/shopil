# Flink workshop attribution

`course_reference/flink_workshop/` is an unmodified copy of the [course Flink workshop](https://github.com/paulavrahami/kafka-python-lesson/tree/c6b1938dae083f681bcbfffa0ac0b866d4958045/flink_workshop) at revision `c6b1938dae083f681bcbfffa0ac0b866d4958045`. `course-manifest.json` holds the SHA-256 of its 23 files, and `tests/test_workshop.py` checks them.

| Component | Version |
| --- | --- |
| Apache Flink | 2.3.0 |
| Kafka SQL connector | 5.1.0-2.3 |
| Apache Kafka | 4.1.2 |
| Python | 3.13.12 |

Running the notebook changes it, so run a copy under the ignored `Output/` folder, one cell at a time. The outputs saved in the course notebook do not prove a new run.

From the host, Kafka is at `127.0.0.1:29094`. Inside the containers it is at `kafka:19092`.

Check the copy without Docker, from the repository root:

```powershell
uv run --directory flink --locked python -m pytest -q
```
