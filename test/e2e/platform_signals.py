"""Verify the Collector's exported OTLP records, including asynchronous spans."""
import json

from harness import emit, wait_for


def attributes(obj):
    return {a["key"]: next(iter(a["value"].values())) for a in obj.get("attributes", [])}


def records(folder, signal, protocol):
    suffix, group = {"traces": ("Spans", "spans"), "metrics": ("Metrics", "metrics"),
                     "logs": ("Logs", "logRecords")}[signal]
    file = folder / (signal + ".jsonl")
    if not file.exists():
        return
    with file.open() as stream:
        for line in stream:
            # A live file can have a partially flushed final record.
            if not line.endswith("\n"):
                break
            assert not any(x in line for x in ("keep-this-out-of-otlp", "fixture-collector-header",
                           "bind a pre-existing service", "Regression fixture meets", "SIMULATED_ORDER_ACCEPTANCE"))
            for item in json.loads(line)["resource" + suffix]:
                resource = attributes(item["resource"])
                if resource.get("test.phase") != protocol:
                    continue
                assert resource["service.name"] == "agentcd-fixture" and resource["service.version"]
                assert resource["k8s.cluster.name"].startswith("agentcd-test-")
                assert resource["k8s.namespace.name"] == "agentcd" and resource["k8s.pod.name"]
                for group_data in item["scope" + suffix]:
                    assert group_data["scope"]["name"] == "agentcd/controller"
                    for row in group_data[group]:
                        yield resource["service.instance.id"], row


def wait_event(folder, protocol, rid):
    def flushed():
        return any(r["eventName"] == "agentcd.run.finished" and attributes(r).get("agentcd.run.id") == rid
                   for _, r in records(folder, "logs", protocol))
    wait_for("end of run exported", flushed, bool, seconds=15)
    # The periodic metric reader flushes independently of the log batch.
    wait_for("rollback duration exported",
             lambda: any(m["name"] == "agentcd.rollback.duration" for _, m in records(folder, "metrics", protocol)),
             bool, seconds=15)

    # A rollback keeps the application busy until the final checkpoint.
    # Keep the Collector online through the next idle patrol and export.
    def healthy_patrol():
        for _, metric in records(folder, "metrics", protocol):
            if metric["name"] != "agentcd.patrol.checks":
                continue
            for sample in metric["sum"]["dataPoints"]:
                labels = attributes(sample)
                if labels.get("mode") == "notify" and labels.get("status") == "Healthy" and int(sample["asInt"]) > 0:
                    return True
        return False
    wait_for("healthy idle patrol exported", healthy_patrol, bool, seconds=20, interval=1)


def verify(folder, protocol, rid, incident=False, restarted=False):
    names = set()
    instances = set()
    roles = set()
    waiting = False
    for instance, m in records(folder, "metrics", protocol):
        instances.add(instance)
        names.add(m["name"])
        for kind in ["gauge", "sum", "histogram"]:
            for point in m.get(kind, {}).get("dataPoints", []):
                labels = attributes(point)
                assert not labels.keys() & {"agentcd.run.id", "app", "pod", "requestId", "subject", "image", "version"}
                if m["name"] == "agentcd.controller.leader":
                    roles.add(int(point["asInt"]))
                if labels.get("queue") == "waiting_decisions" and int(point["asInt"]) > 0:
                    waiting = True
    required = {"api.requests", "api.request.duration", "commands", "command.duration", "controller.ready",
                "controller.queue.depth", "controller.recovery.duration", "operation.duration", "operations",
                "go.goroutines", "go.heap.alloc", "runs", "run.duration", "run.transitions", "registry.syncs",
                "registry.sync.duration", "registry.versions", "rollback.duration", "client.requests",
                "events.published", "retention.sweep.duration", "patrol.checks",
                "client.request.duration"}
    if incident:
        required |= {"incidents", "notification.attempts", "notification.attempt.duration"}
        assert waiting
    missing = {"agentcd." + n for n in required} - names
    expected = 4 if restarted else 2
    assert not missing and len(instances) == expected and roles == {0, 1}, (missing, len(instances), roles)
    spans = {s["spanId"]: s for _, s in records(folder, "traces", protocol)}
    op, = [s for s in spans.values() if s["name"] == "agentcd.operation deploy"
           and attributes(s).get("agentcd.run.id") == rid]
    parent = spans[op["parentSpanId"]]
    server = spans[parent["parentSpanId"]]
    assert parent["name"] == "agentcd.command" and attributes(parent)["command"] == "release"
    assert server["name"] == "POST /v1/releases" and server["traceId"] == parent["traceId"] == op["traceId"]
    logs = [r for _, r in records(folder, "logs", protocol) if attributes(r).get("agentcd.run.id") == rid]
    assert any(x["eventName"] == "agentcd.operation" and x.get("traceId") == op["traceId"]
               and x.get("spanId") == op["spanId"] for x in logs)
    if restarted:
        initial, = [instance for instance, row in records(folder, "traces", protocol) if row["spanId"] == op["spanId"]]
        assert any(instance != initial and row.get("traceId") == op["traceId"]
                   and attributes(row).get("agentcd.run.id") == rid and row["eventName"] == "agentcd.run.finished"
                   for instance, row in records(folder, "logs", protocol)), "new leader lost original trace"
    if incident:
        assert any(x["eventName"] == "agentcd.release.incident" and x.get("severityText") == "WARN"
                   and attributes(x).get("reason") == "DECISION_TIMEOUT" for x in logs)
    emit("otlp-collector", protocol=protocol, tls=True, metrics=len(names), controllerInstances=len(instances),
         roles=sorted(roles), waitingDecisionObserved=waiting, healthyPatrolObserved=True, traceId=op["traceId"],
         requestCommandOperationLinked=True, correlatedLogs=True, warning=incident,
         traceContinuedAfterRestart=restarted, fixtureFieldsExcluded=True)
