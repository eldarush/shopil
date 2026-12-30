"""Wrong SQL must be refused before a topic exists, so no event can ever reach it."""

import json
import shutil
from pathlib import Path

import pytest
from shopil_flink import gateway_contract as contract
from shopil_flink import job

# What the real Flink 2.3.0 answered to DESCRIBE for the four SELECTs in flink/sql.
DESCRIBED = json.loads((Path(__file__).parent / "fixtures" / "described_columns.json").read_text(encoding="utf-8"))
GOOD_PLAN = "Sink(changelogMode=[NONE])\n+- Calc(changelogMode=[I])"


class RecordingGateway:
    """Answers like Flink, without Flink, and remembers every statement."""
    session = "recorded"

    def __init__(self, described=DESCRIBED, plan=GOOD_PLAN):
        self.described, self.plan, self.statements = described, plan, []

    def query(self, sql):
        self.statements.append(sql)
        if sql.startswith("DESCRIBE check_"):
            return self.described[sql.removeprefix("DESCRIBE check_")]
        return [{"result": self.plan, "job id": "job-1"}]

    def request(self, method, path):
        return {"version": "2.3.0"}

    def close(self):
        pass


@pytest.fixture
def sql(tmp_path):
    return Path(shutil.copytree(contract.SQL, tmp_path / "sql"))


@pytest.fixture
def refused(tmp_path, monkeypatch):
    """Try to start with this gateway. Return the error, after checking that nothing was created."""
    def attempt(gateway):
        monkeypatch.setattr(job, "Gateway", lambda url, name: gateway)
        monkeypatch.setattr(job, "create_topics", lambda *a, **k: pytest.fail("topics were created"))
        with pytest.raises(ValueError) as error:
            job.start(tmp_path / "run-1" / "manifest.json")
        assert not (tmp_path / "run-1" / "manifest.json").exists()
        assert not any(statement.startswith("EXECUTE") for statement in gateway.statements)
        return str(error.value)
    return attempt


def changed(result, column, **values):
    return DESCRIBED | {result: [row | values if row["name"] == column else row for row in DESCRIBED[result]]}


def test_a_correct_start_submits_all_four_inserts_in_one_request(tmp_path, monkeypatch):
    gateway = RecordingGateway()
    monkeypatch.setattr(job, "Gateway", lambda url, name: gateway)
    monkeypatch.setattr(job, "create_topics", lambda names, record: None)
    monkeypatch.setattr(job, "wait_until_running", lambda job_id: {"state": "RUNNING"})
    assert job.start(tmp_path / "run-1" / "manifest.json") == "job-1"

    [block] = [statement for statement in gateway.statements if statement.startswith("EXECUTE")]
    assert gateway.statements[-1] == block
    assert [block.count(f"INSERT INTO sink_{result}\n") for result in contract.RESULTS] == [1, 1, 1, 1]
    assert block.startswith("EXECUTE STATEMENT SET BEGIN") and block.endswith(";\nEND")
    manifest = json.loads((tmp_path / "run-1" / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["topics"] == {result: f"shopil_run-1_{result}" for result in contract.RESULTS}
    # Python reaches Kafka from outside Docker, and Flink from inside it.
    assert (manifest["bootstrap_servers"], manifest["internal_bootstrap_servers"]) == ("127.0.0.1:29094", "kafka:19092")
    tables = [statement for statement in gateway.statements if "'connector'" in statement]
    assert len(tables) == 5 and all("'kafka:19092'" in table for table in tables)
    assert sum("'sink.delivery-guarantee' = 'at-least-once'" in table for table in tables) == 4
    with pytest.raises(ValueError, match="already started"):
        job.start(tmp_path / "run-1" / "manifest.json")


def test_cleanup_of_a_run_that_never_started_says_so(tmp_path):
    with pytest.raises(ValueError, match="was never started"):
        job.cleanup(tmp_path / "wrong-folder" / "manifest.json")


def test_swapped_counters_are_refused(refused):
    columns = list(DESCRIBED["metrics_1m"])
    columns[6], columns[7] = columns[7], columns[6]
    assert "sink_metrics_1m expects the columns" in refused(RecordingGateway(DESCRIBED | {"metrics_1m": columns}))


def test_money_that_is_not_whole_agorot_is_refused(refused):
    described = changed("metrics_5m", "order_amount_cents", type="DECIMAL(10, 2)")
    assert "sink_metrics_5m expects the columns" in refused(RecordingGateway(described))


def test_an_average_that_is_never_null_is_refused(refused):
    described = changed("top2_1m", "avg_rating", null=False)
    assert "avg_rating must be NULL without reviews" in refused(RecordingGateway(described))


def test_a_result_that_can_still_change_is_refused(refused):
    plan = GOOD_PLAN + "\n   +- GroupAggregate(changelogMode=[I,UA])"
    assert "Every result must be final" in refused(RecordingGateway(plan=plan))


def test_a_missing_result_is_refused(sql):
    (sql / "14_insert_alerts_1m.sql").unlink()
    with pytest.raises(ValueError, match="No SQL file fills alerts_1m"):
        contract.read_sql(sql)


def test_a_repeated_insert_is_refused(sql):
    shutil.copy(sql / "13_insert_top2_1m.sql", sql / "15_again.sql")
    with pytest.raises(ValueError, match="15_again.sql must be the only INSERT INTO"):
        contract.read_sql(sql)


def test_two_statements_in_one_file_are_refused(sql):
    with (sql / "11_insert_metrics_1m.sql").open("a", encoding="utf-8") as file:
        file.write(";\nINSERT INTO sink_metrics_5m SELECT * FROM metrics_5m")
    with pytest.raises(ValueError, match="11_insert_metrics_1m.sql must hold exactly one statement"):
        contract.read_sql(sql)
