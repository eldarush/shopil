"""Send SQL to Flink through its SQL Gateway."""

import time

import requests


class Gateway:
    def __init__(self, url, name):
        """Open a session. Tables and views live only inside it, and its jobs get `name`."""
        self.url = url
        self.http = requests.Session()
        self.http.trust_env = False  # A company proxy must not catch local calls.
        self.session = self.request("POST", "/v1/sessions", json={"properties": {
            "execution.runtime-mode": "STREAMING",
            "table.local-time-zone": "UTC",
            "parallelism.default": "1",
            "execution.checkpointing.interval": "5s",
            "pipeline.name": name,
        }})["sessionHandle"]

    def request(self, method, path, **options):
        response = self.http.request(method, self.url + path, timeout=30, **options)
        if not response.ok:
            raise RuntimeError(f"Flink refused the request: {reason(response.text)}")
        return response.json()

    def query(self, sql, timeout=60):
        """Return every row of one statement. `op` says whether Flink added, changed or removed it."""
        base = f"/v1/sessions/{self.session}"
        operation = self.request("POST", f"{base}/statements", json={"statement": sql})["operationHandle"]
        page = f"{base}/operations/{operation}/result/0?rowFormat=JSON"
        rows = []
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            data = self.request("GET", page)
            if data["resultType"] == "NOT_READY":
                time.sleep(0.2)
                continue
            names = [column["name"] for column in data["results"]["columns"]]
            rows += [{"op": row["kind"], **dict(zip(names, row["fields"]))} for row in data["results"]["data"]]
            if data["resultType"] == "EOS":
                return rows
            page = data["nextResultUri"]
        raise TimeoutError(sql)

    def close(self):
        """Running jobs continue. Only the session's tables and views disappear."""
        self.request("DELETE", f"/v1/sessions/{self.session}")
        self.http.close()


def reason(text):
    """Flink answers with a long Java trace. The last cause says what is wrong."""
    return text.replace("\\n", "\n").replace("\\t", "").rpartition("Caused by: ")[2].partition("\nat ")[0][:2000]
