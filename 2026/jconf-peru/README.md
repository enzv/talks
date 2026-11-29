# JCCF

A legacy JVM can use host memory to size its heap. The resulting heap can
exceed what the container has available. This JConf Perú lab asks whether we
can identify risky JVM builds before moving a Kubernetes cluster to cgroups v2.

## What the lab measures

| Phase | Environment | Evidence |
| --- | --- | --- |
| Predict | K3s 1.34, cgroups v1 | [The eBPF detector](fingerprint.c) identifies each HotSpot build and predicts its cgroups v2 support. The [Go loader](main.go) exports the prediction over OTLP. |
| Observe | K3s 1.35, cgroups v2 | OpenTelemetry collects working-set samples and Kubernetes reports how each container terminated. |

Both phases run the same [Java workload](Wait.java) on nine pinned builds from
Java 8 through 16. Each Pod has a 256 MiB memory limit. The workload waits 45
seconds, then allocates memory in 8 MiB stages. Its target is 60% of the maximum
heap that the JVM reports, capped at 512 MiB.
Each workload runs for up to 120 seconds, including the initial wait.

Separate Pods let `jcmd` report the maximum heap without affecting the measured
workloads. Before observation, a calibration run compares OTLP measurements
with reads from the cgroup and selects a collection interval.

## Run the lab

Use x86-64 Linux with KVM access. The host needs GNU Make, Lima 2.1.4, QEMU 6.2
or newer, Go 1.26 or newer, Clang, Skopeo, curl, and jq.

    $ make

The first run downloads and verifies the pinned artifacts. Later runs reuse
`.cache/` and both VMs when they pass the preflight checks. On the development
host, a run with the cache and VMs ready took about 11 minutes.

- `make test` runs local Go tests and vet.
- `make lab` runs the experiment and keeps the Pods for inspection.
- `make clean` removes the lab VMs and temporary state. It keeps `.cache/` and
  the results.

After `make lab`, inspect the two sets of Pods.

    $ limactl shell jccf-134 -- sudo k3s kubectl get pods -n jccf
    $ limactl shell jccf-135 -- sudo k3s kubectl get pods -n jccf

## Read the results

[results.json](results.json) has one entry per JVM build.

| Field | Meaning |
| --- | --- |
| `version` | The exact HotSpot build that eBPF identified. |
| `supported` | The detector's prediction of cgroups v2 support. |
| `heap_bytes` | The maximum heap reported by `jcmd`, in bytes. |
| `oom` | Whether Kubernetes recorded `OOMKilled`. |
| `samples` | Pairs of milliseconds since container start and working-set bytes. |

An unknown prediction, missing heap measurement, or missing termination result
appears as `null`.

In the recorded run, the seven pinned builds from Java 8 through 14 were
`OOMKilled`. The Java 15 and 16 builds completed.

[frequency-trails.svg](frequency-trails.svg) plots the working set as a percentage
of the container limit. It weights the sample distribution by memory use and
scales each curve to its own peak. The plot uses samples from the allocation
phase. See [Brendan Gregg's Frequency Trails](https://www.brendangregg.com/FrequencyTrails/modes.html).
