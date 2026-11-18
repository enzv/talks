# OpenTelemetry Goes Beyond Your Services

checkout-api is slow. Its request traces show where time is spent inside the
service, but the application has not changed. The missing work is elsewhere:
an infrastructure process is consuming the same CPU budget as the service.

This lab uses a reported Fluent Bit defect as the competing workload. The
symptoms appear in checkout-api. Host metrics and Linux cgroup counters show
the resource limit. OpenTelemetry eBPF profiles lead to the process and its
native call path. Upgrading Fluent Bit fixes the incident without restarting
the application.

The VM, log input, HTTP requests, and CPU quota are synthetic and isolated.
This is a reproduction of a reported software defect, not a claim about a
production outage. Fluent Bit 4.0.10 and 4.0.11 are historical lab versions;
they are not recommendations for deployment.

## Start the investigation

On a Linux host with QEMU/KVM, run:

    $ make lab

The command creates the dedicated Ubuntu VM and starts the instrumented
checkout-api, OpenTelemetry Collector, eBPF Profiler, Fluent Bit, synthetic
log input, and a steady HTTP client. The lab command returns after a 30-second
profile window and leaves the VM running with the incident active. It prints
the VM login command and writes one `flamegraph.svg` beside this README.

Connect to the VM:

    $ limactl shell otel-host-contention-lab

Start with the symptom. Follow the request traces:

    $ sudo less -S +F /tmp/host-contention-lab/traces.json

Press Ctrl-C to stop following. Search for `checkout-api` and `/work`. The
server spans belong to the same application process throughout this lab. They
show what users experience; they do not account for CPU consumed by another
process.

Now look at process CPU metrics:

    $ sudo less -S +F /tmp/host-contention-lab/metrics.json

Find `process.cpu.time` and inspect its `process.pid` and
`process.executable.path` attributes. The metric is cumulative. Compare points
for the same PID over time; a process name by itself is not an identity.

Check the kernel's view of the shared CPU limit:

    $ sudo systemctl show -p ControlGroup --value host-contention-lab.slice
    $ sudo cat "/sys/fs/cgroup$(systemctl show -p ControlGroup --value host-contention-lab.slice)/cpu.stat"

Read `cpu.stat` again after a few seconds. `nr_throttled` counts periods in
which the quota was exhausted. `throttled_usec` records time tasks in the
cgroup spent throttled. These are cgroup v2 counters, read directly from the
kernel; the Collector does not claim to export them.

List the busiest processes and their cgroups:

    $ ps -eo pid,comm,%cpu,cgroup,args --sort=-%cpu | head

The service and the logging process share a quota of 0.8 CPU. The HTTP client,
Collector, and profiler run outside it. This placement makes competition easy
to reproduce and is intentionally artificial.

Open `flamegraph.svg` on the host. Search for the process and inspect the wide
frames below it. Frame width represents the number of on-CPU samples in that
stack. It is a share of the samples in this profile, not a percentage of a CPU
core. The profile is collected during the incident window and filtered to the
observed Fluent Bit PID before rendering.

## What the profile reveals

The profile points into Fluent Bit's threaded `tail` input and its event-loop
path. The input processor uses `rewrite_tag`, which emits records back into the
pipeline. This interaction is the important part of the configuration; an
idle Fluent Bit process or an arbitrary CPU loop would not reproduce the
reported issue.

The local OTLP Profiles export contains sampled stacks and executable mapping
addresses. The E2E resolves native addresses only when they map to the exact
Fluent Bit ELF used in that phase. The SVG is rendered from those real stacks;
it does not add synthetic frames. Native symbol names depend on the binary,
captured mapping, and stack quality.

The reproduction follows [Fluent Bit issue #10529](https://github.com/fluent/fluent-bit/issues/10529).
The fix landed in [PR #10922](https://github.com/fluent/fluent-bit/pull/10922),
was backported in [PR #10934](https://github.com/fluent/fluent-bit/pull/10934),
and shipped in [v4.0.11](https://fluentbit.io/announcements/v4.0.11/).
The affected behavior involves selecting the event loop for a collector
created by an input processor when the input is threaded. The lab compares
4.0.10 with the workaround (`threaded: false`), 4.0.10 with the affected
configuration (`threaded: true`), and 4.0.11 with that same affected
configuration.

## Run the automated experiment

    $ make test
    $ make
    $ less result.json

`make test` runs local tests without creating a VM. `make` starts from a fresh
dedicated VM, validates trace and profile ingestion, then measures baseline,
fault, and recovery phases with the same request rate and cgroup quota. During
recovery it upgrades only Fluent Bit. checkout-api keeps its PID and start time.

The compact `result.json` is the authoritative report. It contains the phase
measurements, process identities, CPU quota counters, profile summary, and
acceptance outcome. `flamegraph.svg` is the only additional project-root
output. Raw Collector and Profiler exports stay in the VM's temporary lab
directory during `make lab`; the automated run parses them in a temporary Go
test directory and removes that directory when it exits.

The automated test fails if the issue does not reproduce, if the measured
profile cannot be attributed to the Fluent Bit process, if fault and recovery
configurations differ, or if the application does not recover. A successful
Collector startup alone does not satisfy the profiling gate.

## Reset

Leave the guest and remove only this lab's VM and generated build files:

    $ make clean

This does not touch other Lima instances. It also leaves the root
`result.json` and `flamegraph.svg` available for review.

## Limits

The eBPF Profiler samples on-CPU stacks. It does not measure scheduler wait
time, run-queue latency, or the duration of an individual syscall. A flame
graph summarizes sampled stacks from a time window; it is not a complete
execution history.

The cgroup quota and CPU affinity create a controlled bottleneck on one guest
CPU. Virtual machine scheduling and profiler sampling add run-to-run variation.
The experiment checks the causal pattern rather than requiring identical
latency values.

Pinned environment: Lima 2.1.4, QEMU 6.2 or later on Linux, Ubuntu Server
24.04 release 20261017, Linux kernel 6.8.0-147-generic, Go 1.26.10, otelc 1.2.0, Collector
Contrib and eBPF Profiler 0.164.0. The image and downloaded binaries are
verified by SHA-256 in the Makefile.
