---
title: "Run a SparkConnect"
date: 2026-12-30
weight: 8
description: >
  Run a Kueue scheduled Spark Operator SparkConnect server
---

{{< feature-state state="alpha" for_version="v0.18" >}}

This guide shows how Kueue admits and suspends Spark Operator `SparkConnect`.
Kueue reserves resources for the server and its maximum executor fleet as one
Workload.

## Before you begin

Install a Spark Operator build whose `SparkConnect` API supports `spec.suspend`,
suspension status transitions, and bounded dynamic allocation. Install Kueue
built with the SparkConnect integration.

Enable the `SparkConnectIntegration` feature gate and add
`sparkoperator.k8s.io/sparkconnect` to the Kueue `integrations.frameworks`
configuration. The SparkConnect integration also enables Kueue's generic `pod`
integration for child Pods. See [change feature gates](/docs/installation/#change-the-feature-gates-configuration)
and [customize Kueue integrations](/docs/installation/#install-a-custom-configured-released-version).

Create a LocalQueue in the SparkConnect namespace and configure the Spark
service account as described in the
[Spark Operator installation guide](https://www.kubeflow.org/docs/components/spark-operator/getting-started/).

## Select a queue

Set the LocalQueue name in the `kueue.x-k8s.io/queue-name` label on the
SparkConnect:

```yaml
metadata:
  labels:
    kueue.x-k8s.io/queue-name: spark-lq
```

## Set resource requests

For queue-managed SparkConnect objects, set positive `coreRequest` values
for both roles. Provide server memory with `spec.server.memory` or a positive
memory request on the main server template container. Provide executor memory
with `spec.executor.memory`, `spark.executor.memory`, or a positive memory
request on the main executor template container. Kueue builds two PodSets: one
server and the executor count. It reserves the server request plus the executor
request multiplied by that count.

For fixed allocation, set `spec.executor.instances`. For dynamic allocation,
set a positive `spec.dynamicAllocation.maxExecutors`; Kueue reserves that
maximum. A bounded `spark.dynamicAllocation.maxExecutors` in `spec.sparkConf`
is also accepted. Dynamic allocation without a maximum is rejected.

Memory requests include the Spark memory overhead and supported executor
additional memory settings, so quota covers the Pod requests Spark creates.

## Suspend and resume

Kueue sets `spec.suspend` while the Workload is waiting or evicted. The Spark
Operator deletes the server, Service, and executor Pods, then reports
`Suspended`. Kueue keeps the reservation until that state is reported. After
admission, Kueue clears `spec.suspend`; the Spark Operator reports `Resuming`
and recreates the resources.

If Kueue's `waitForPodsReady` setting is enabled, SparkConnect becomes ready
when the Spark Operator reports the server state as `Ready`.

## Allow preemption

Kueue protects SparkConnect Workloads from scheduler preemption by default.
To opt in, set this annotation at creation and select a Kueue
`WorkloadPriorityClass`:

```yaml
metadata:
  annotations:
    kueue.x-k8s.io/spark-connect-preemptible: "true"
  labels:
    kueue.x-k8s.io/priority-class: interactive-preemptible
```

Kueue first looks for a solution without SparkConnect victims. If that
fails, the ClusterQueue preemption policy governs which opted-in
SparkConnect Workloads are eligible.

## Set the idle timeout

Queue-managed SparkConnect objects require a positive timeout. This
sample uses the experimental 15-minute policy:

```yaml
metadata:
  annotations:
    kueue.x-k8s.io/spark-connect-idle-timeout: 15m
```

Automatic idle suspension is pending RHAIGW-751. C2 needs a fresh,
healthy activity report tied to the current server Pod. The idle clock
starts at Ready before the first client RPC. Keepalives do not reset it,
and an in-flight RPC prevents suspension. C2 keeps quota reserved
until C1 finishes tearing down the server and executors.

## Sample SparkConnect

{{< include "examples/jobs/sample-sparkconnect.yaml" "yaml" >}}
