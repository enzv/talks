package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"debug/elf"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

var e2e = flag.Bool("e2e", false, "run tests against the dedicated Lima VM")
var labMode = flag.Bool("lab", false, "leave the dedicated Lima lab running")

const (
	e2eInstance          = "otel-host-contention-lab"
	collectorUnit        = "otelcol-contrib.service"
	profilerUnit         = "otelcol-ebpf-profiler.service"
	fluentBitUnit        = "fluent-bit-lab.service"
	serverUnit           = "checkout-api-lab.service"
	cpuGroupUnit         = "host-contention-lab.slice"
	guestLabDirectory    = "/tmp/host-contention-lab"
	guestPlainBinary     = guestLabDirectory + "/client"
	guestServerBinary    = guestLabDirectory + "/checkout-api"
	guestFluentBit010    = "/opt/fluent-bit/4.0.10/bin/fluent-bit"
	guestFluentBit011    = "/opt/fluent-bit/4.0.11/bin/fluent-bit"
	guestBaselineConfig  = guestLabDirectory + "/fluent-bit-baseline.yaml"
	guestIncidentConfig  = guestLabDirectory + "/fluent-bit-incident.yaml"
	guestParserConfig    = guestLabDirectory + "/parsers.conf"
	guestLogDirectory    = guestLabDirectory + "/fluent-logs"
	guestLogPath         = guestLogDirectory + "/events.log"
	cpuPeriodUS          = int64(100000)
	cpuQuotaUS           = int64(80000)
	metricInterval       = 250 * time.Millisecond
	warmupDuration       = 10 * time.Second
	logRecords           = 800
	logRate              = 20
	logSeed              = uint64(20261115)
	profileSampleLimit   = 30
	serverCPU            = 1
	fluentBitCPU         = 1
	loadgenCPU           = 2
	telemetryCPU         = 3
	flameGraphScriptPath = "/tmp/host-contention-poc/bin/flamegraph.pl"
)

type processIdentity struct {
	PID        int    `json:"pid"`
	StartTicks uint64 `json:"start_ticks"`
	State      string `json:"-"`
}

type environmentReport struct {
	Kernel    string `json:"kernel"`
	Ubuntu    string `json:"ubuntu"`
	Arch      string `json:"arch"`
	Go        string `json:"go"`
	Lima      string `json:"lima"`
	QEMU      string `json:"qemu"`
	Collector string `json:"collector"`
	Profiler  string `json:"profiler"`
}

type experimentConfig struct {
	CPUQuota       string `json:"cpu_max"`
	RequestRate    int    `json:"request_hz"`
	WarmupSeconds  int    `json:"warmup_s"`
	MeasureSeconds int    `json:"measure_s"`
	ProfileRate    int    `json:"profile_hz"`
	ServerCPU      int    `json:"server_cpu"`
	LoadgenCPU     int    `json:"loadgen_cpu"`
}

type inputReport struct {
	Seed    uint64 `json:"seed"`
	Rate    int    `json:"rate_hz"`
	Records int    `json:"records"`
	Bytes   int64  `json:"bytes"`
	SHA256  string `json:"sha256"`
}

type httpReport struct {
	Requests int     `json:"requests"`
	Spans    int     `json:"spans"`
	Errors   int     `json:"errors"`
	Offered  int     `json:"offered"`
	Started  int     `json:"started"`
	Drops    int     `json:"drops"`
	P95MS    float64 `json:"p95_ms"`
}

type cpuGroupStats struct {
	UsageUsec     int64 `json:"usage_usec"`
	UserUsec      int64 `json:"user_usec"`
	SystemUsec    int64 `json:"system_usec"`
	Periods       int64 `json:"nr_periods"`
	Throttled     int64 `json:"nr_throttled"`
	ThrottledUsec int64 `json:"throttled_usec"`
}

type pipelineMetrics struct {
	TailRecords    int64 `json:"tail_records"`
	EmitterRecords int64 `json:"emitter_records"`
	OutputRecords  int64 `json:"output_records"`
}

type cpuReport struct {
	Seconds float64 `json:"seconds"`
	Cores   float64 `json:"cores"`
	Points  int     `json:"points"`
}

type profileReport struct {
	Samples           int            `json:"samples"`
	SymbolizedSamples int            `json:"symbolized_samples"`
	SymbolizedPercent float64        `json:"symbolized_percent"`
	KernelSamples     int            `json:"kernel_samples"`
	UserspaceSamples  int            `json:"userspace_samples"`
	Hotpath           string         `json:"hotpath,omitempty"`
	HotpathSamples    int            `json:"hotpath_samples"`
	Folded            map[string]int `json:"-"`
}

type fluentBitReport struct {
	Version    string `json:"version"`
	PID        int    `json:"pid"`
	StartTicks uint64 `json:"start_ticks"`
	SHA256     string `json:"sha256"`
}

type phaseReport struct {
	FluentBit      fluentBitReport `json:"fluent_bit"`
	ConfigSHA256   string          `json:"config_sha256"`
	Window         [2]string       `json:"window"`
	HTTP           httpReport      `json:"http"`
	AgentCPU       cpuReport       `json:"agent_cpu"`
	ApplicationCPU cpuReport       `json:"application_cpu"`
	Cgroup         cpuGroupStats   `json:"cgroup"`
	Pipeline       pipelineMetrics `json:"pipeline"`
	Profile        profileReport   `json:"profile"`
	startNS        int64
	endNS          int64
}

type diagnosisReport struct {
	Process           string  `json:"process"`
	PID               int     `json:"pid"`
	StartTicks        uint64  `json:"start_ticks"`
	Hotpath           string  `json:"hotpath"`
	Samples           int     `json:"samples"`
	SymbolizedPercent float64 `json:"symbolized_percent"`
}

type e2eReport struct {
	Experiment  string            `json:"experiment"`
	OK          bool              `json:"ok"`
	Fail        string            `json:"fail,omitempty"`
	Time        string            `json:"time"`
	Environment environmentReport `json:"environment"`
	Config      experimentConfig  `json:"configuration"`
	Input       inputReport       `json:"input"`
	CheckoutAPI processIdentity   `json:"checkout_api"`
	Baseline    *phaseReport      `json:"baseline,omitempty"`
	Fault       *phaseReport      `json:"fault,omitempty"`
	Recovery    *phaseReport      `json:"recovery,omitempty"`
	Diagnosis   *diagnosisReport  `json:"diagnosis,omitempty"`
}

type processCPUPoint struct {
	TimeNS int64
	Value  float64
}

type elfFunction struct {
	Start uint64
	End   uint64
	Name  string
}

type elfLoadSegment struct {
	Offset uint64
	Vaddr  uint64
	Filesz uint64
}

type elfImage struct {
	GuestPath string
	BuildID   string
	Functions []elfFunction
	Loads     []elfLoadSegment
}

type e2eRunner struct {
	t               *testing.T
	ctx             context.Context
	tmp             string
	report          e2eReport
	server          processIdentity
	fluentBit       processIdentity
	client          processIdentity
	loggen          processIdentity
	serverStarted   bool
	fluentStarted   bool
	clientStarted   bool
	loggenStarted   bool
	servicesStarted bool
	cpuGroupCreated bool
	cpuGroupPath    string
	leaveRunning    bool
	guestReady      bool
	elfImages       map[string]*elfImage
	binarySHA       map[string]string
	cleanupCancel   context.CancelFunc
}

func TestE2E(t *testing.T) {
	if !*e2e {
		t.Skip("set -e2e to run the real Linux experiment")
	}
	for _, path := range []string{"result.json", "flamegraph.svg"} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("remove stale %s: %v", path, err)
		}
	}
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt,
		syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signalCtx, 30*time.Minute)
	defer cancel()
	r := newE2ERunner(t, ctx)
	defer r.cleanup()
	if err := r.run(); err != nil {
		r.resetContextForCleanup()
		r.report.OK = false
		r.report.Fail = conciseError(err)
		if writeErr := writeReport("result.json", r.report); writeErr != nil {
			t.Errorf("write failure report: %v", writeErr)
		}
		t.Fatalf("E2E failed: %v", err)
	}
	if err := r.writeFlamegraph("flamegraph.svg"); err != nil {
		r.report.OK = false
		r.report.Fail = conciseError(err)
		if writeErr := writeReport("result.json", r.report); writeErr != nil {
			t.Errorf("write failure report: %v", writeErr)
		}
		t.Fatalf("write flamegraph: %v", err)
	}
	r.report.OK = true
	if err := writeReport("result.json", r.report); err != nil {
		_ = os.Remove("flamegraph.svg")
		t.Fatalf("write result.json: %v", err)
	}
	printSummary(t, r.report)
}

func TestLab(t *testing.T) {
	if !*labMode {
		t.Skip("set -lab to leave the dedicated Lima lab running")
	}
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt,
		syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signalCtx, 30*time.Minute)
	defer cancel()
	r := newE2ERunner(t, ctx)
	defer r.cleanup()
	if err := r.prepare(); err != nil {
		t.Fatalf("prepare lab: %v", err)
	}
	if err := r.generateInput(300, 100, logSeed); err != nil {
		t.Fatal(err)
	}
	if _, err := r.startFluentBit("4.0.10", guestIncidentConfig, true); err != nil {
		t.Fatal(err)
	}
	metrics, err := r.waitForPipeline(1, 20*time.Second)
	if err != nil || metrics.OutputRecords == 0 {
		t.Fatalf("rewrite_tag did not route records: %+v (%v)", metrics, err)
	}
	if err := r.sleep(warmupDuration); err != nil {
		t.Fatal(err)
	}
	id, err := r.startProcess(loadgenCPU, guestPlainBinary, nil,
		[]string{"-mode=client", "-duration=24h", "-rate=" +
			strconv.Itoa(scenarioRate)}, "client-lab.log")
	if err != nil {
		t.Fatal(err)
	}
	r.client, r.clientStarted = id, true
	if err := r.verifyOutsideCPUGroup(id, loadgenCPU); err != nil {
		t.Fatal(err)
	}
	profileStart := r.guestNowNS()
	if err := r.sleep(scenarioDuration); err != nil {
		t.Fatal(err)
	}
	profileEnd := r.guestNowNS()
	profilePath := filepath.Join(r.tmp, "lab-profiles.json")
	if err := r.copyGuestFile(guestLabDirectory+"/profiles.json", profilePath); err != nil {
		t.Fatal(err)
	}
	profile, err := parseProfiles(profilePath, r.fluentBit.PID,
		profileStart, profileEnd,
		r.elfImages["4.0.10"])
	if err != nil {
		t.Fatalf("parse lab CPU profile: %v", err)
	}
	if profile.Samples == 0 || profile.SymbolizedSamples == 0 {
		t.Fatalf("lab profile has no symbolized Fluent Bit samples: %+v",
			profile)
	}
	r.report.Fault = &phaseReport{
		FluentBit: fluentBitReport{
			Version: "4.0.10", PID: r.fluentBit.PID,
			StartTicks: r.fluentBit.StartTicks,
			SHA256:     r.binarySHA["4.0.10"],
		},
		Profile: profile,
		startNS: profileStart,
		endNS:   profileEnd,
	}
	if err := r.writeFlamegraph("flamegraph.svg"); err != nil {
		t.Fatalf("write lab flamegraph: %v", err)
	}
	r.leaveRunning = true
	t.Logf("Lab incident is active. Connect with: limactl shell %s", e2eInstance)
	t.Log("Application spans: less -S +F /tmp/host-contention-lab/traces.json")
	t.Log("Process metrics: less -S +F /tmp/host-contention-lab/metrics.json")
	t.Log("CPU profiles: less -S +F /tmp/host-contention-lab/profiles.json")
	t.Logf("Cgroup quota counters: cat %s/cpu.stat", r.cpuGroupPath)
	t.Log("Fluent Bit pipeline counters: curl -s http://127.0.0.1:2020/api/v1/metrics")
	t.Log("Incident flamegraph: flamegraph.svg")
	t.Log("The workload and telemetry processes remain inside this dedicated VM.")
}

func newE2ERunner(t *testing.T, ctx context.Context) *e2eRunner {
	t.Helper()
	return &e2eRunner{
		t: t, ctx: ctx, tmp: t.TempDir(),
		elfImages: make(map[string]*elfImage),
		binarySHA: make(map[string]string),
		report: e2eReport{
			Experiment: "fluent-bit-host-cpu-contention",
			Time:       time.Now().UTC().Format(time.RFC3339),
			Config: experimentConfig{
				CPUQuota:       fmt.Sprintf("%d %d", cpuQuotaUS, cpuPeriodUS),
				RequestRate:    scenarioRate,
				WarmupSeconds:  int(warmupDuration / time.Second),
				MeasureSeconds: int(scenarioDuration / time.Second),
				ProfileRate:    49,
				ServerCPU:      serverCPU,
				LoadgenCPU:     loadgenCPU,
			},
		},
	}
}

func (r *e2eRunner) run() error {
	if err := r.prepare(); err != nil {
		return err
	}
	baseline, err := r.runPhase("baseline", "4.0.10", guestBaselineConfig)
	if err != nil {
		return fmt.Errorf("baseline: %w", err)
	}
	r.report.Baseline = baseline
	if err := validateBaseline(baseline); err != nil {
		return err
	}
	fault, err := r.runPhase("fault", "4.0.10", guestIncidentConfig)
	if err != nil {
		return fmt.Errorf("fault: %w", err)
	}
	r.report.Fault = fault
	if err := validateFault(baseline, fault); err != nil {
		return err
	}
	recovery, err := r.runPhase("recovery", "4.0.11", guestIncidentConfig)
	if err != nil {
		return fmt.Errorf("recovery: %w", err)
	}
	r.report.Recovery = recovery
	r.report.Diagnosis = &diagnosisReport{
		Process: "fluent-bit", PID: fault.FluentBit.PID,
		StartTicks: fault.FluentBit.StartTicks, Hotpath: fault.Profile.Hotpath,
		Samples:           fault.Profile.Samples,
		SymbolizedPercent: fault.Profile.SymbolizedPercent,
	}
	return evaluateE2EReport(&r.report)
}

func (r *e2eRunner) prepare() error {
	if err := r.verifyHost(); err != nil {
		return err
	}
	if err := r.verifyQEMU(); err != nil {
		return err
	}
	if err := r.verifyGuest(); err != nil {
		return err
	}
	if err := r.clearLabFiles(); err != nil {
		return err
	}
	if err := r.verifyComponents(); err != nil {
		return err
	}
	if err := r.startTelemetry(); err != nil {
		return err
	}
	if err := r.createCPUGroup(); err != nil {
		return err
	}
	if err := r.startServer(); err != nil {
		return err
	}
	if err := r.verifyTraceIngestion(); err != nil {
		return err
	}
	if err := r.verifyProfiler(); err != nil {
		return err
	}
	return r.verifyHostmetrics()
}

func (r *e2eRunner) verifyHost() error {
	if runtime.GOOS != "linux" {
		return fmt.Errorf("host must be Linux with native QEMU/KVM; got %s", runtime.GOOS)
	}
	if runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64" {
		return fmt.Errorf("unsupported host architecture %s", runtime.GOARCH)
	}
	for _, name := range []string{"limactl", "git", "go", "perl", "sha256sum"} {
		if _, err := exec.LookPath(name); err != nil {
			return fmt.Errorf("required host tool %s: %w", name, err)
		}
	}
	kvm, err := os.OpenFile("/dev/kvm", os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("/dev/kvm must be readable and writable: %w", err)
	}
	_ = kvm.Close()
	for _, check := range [][]string{
		{"go", "version"}, {"limactl", "--version"},
	} {
		if _, err := commandOutput(r.ctx, check[0], check[1:]...); err != nil {
			return err
		}
	}
	goVersion, err := commandOutput(r.ctx, "go", "version")
	if err != nil {
		return err
	}
	limaVersion, err := commandOutput(r.ctx, "limactl", "--version")
	if err != nil {
		return err
	}
	qemuBinary := "qemu-system-x86_64"
	if runtime.GOARCH == "arm64" {
		qemuBinary = "qemu-system-aarch64"
	}
	qemuVersion, err := commandOutput(r.ctx, qemuBinary, "--version")
	if err != nil {
		return err
	}
	if !strings.Contains(goVersion, "go1.26.10") ||
		!strings.Contains(limaVersion, "2.1.4") ||
		!versionAtLeast(lastField(qemuVersion), "6.2.0") {
		return fmt.Errorf("unexpected or unsupported toolchain versions (QEMU >= 6.2.0): %s; %s; %s",
			strings.TrimSpace(goVersion), strings.TrimSpace(limaVersion),
			firstLine(qemuVersion))
	}
	if _, err := os.Stat(flameGraphScriptPath); err != nil {
		return fmt.Errorf("pinned FlameGraph script missing: %w", err)
	}
	if output, err := commandOutput(r.ctx, "perl", "-c", flameGraphScriptPath); err != nil ||
		!strings.Contains(output, "syntax OK") {
		return fmt.Errorf("validate FlameGraph script: %s (%v)", output, err)
	}
	buildInfo, err := commandOutput(r.ctx, "go", "version", "-m",
		filepath.Join(filepath.Dir(flameGraphScriptPath), "otelc"))
	if err != nil || !strings.Contains(buildInfo,
		"mod\tgo.opentelemetry.io/otelc\tv1.2.0\t") {
		return fmt.Errorf("otelc v1.2.0 unavailable: %s (%v)",
			strings.TrimSpace(buildInfo), err)
	}
	r.report.Environment.Go = strings.TrimPrefix(strings.Fields(goVersion)[2], "go")
	r.report.Environment.Lima = lastField(limaVersion)
	r.report.Environment.QEMU = lastField(qemuVersion)
	return nil
}

func (r *e2eRunner) verifyQEMU() error {
	output, err := commandOutput(r.ctx, "ps", "-eo", "pid=,args=")
	if err != nil {
		return fmt.Errorf("inspect QEMU process: %w", err)
	}
	binary := "qemu-system-x86_64"
	if runtime.GOARCH == "arm64" {
		binary = "qemu-system-aarch64"
	}
	for _, line := range strings.Split(output, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || filepath.Base(fields[1]) != binary ||
			!strings.Contains(line, e2eInstance) {
			continue
		}
		if strings.Contains(line, "accel=kvm") || strings.Contains(line, "-accel kvm") {
			return nil
		}
		return fmt.Errorf("Lima VM is not using KVM: %s", strings.TrimSpace(line))
	}
	return fmt.Errorf("no QEMU process found for Lima instance %s", e2eInstance)
}

func (r *e2eRunner) verifyGuest() error {
	if _, err := r.guest("sudo", "timedatectl", "set-ntp", "false"); err != nil {
		return fmt.Errorf("disable guest NTP: %w", err)
	}
	script := strings.Join([]string{
		"set -eu",
		"test \"$(ps -p 1 -o comm= | tr -d ' ')\" = systemd",
		". /etc/os-release",
		"test \"$VERSION_ID\" = 24.04",
		"test \"$(uname -r)\" = 6.8.0-147-generic",
		"test \"$(nproc --all)\" -eq 4",
		"test \"$(uname -m)\" = x86_64 || test \"$(uname -m)\" = aarch64",
		"test -r /sys/kernel/btf/vmlinux",
		"grep -q '^CONFIG_BPF=y$' /boot/config-$(uname -r)",
		"grep -q '^CONFIG_PERF_EVENTS=y$' /boot/config-$(uname -r)",
		"grep -q '^CONFIG_DEBUG_INFO_BTF=y$' /boot/config-$(uname -r)",
		"grep -qw cpu /sys/fs/cgroup/cgroup.controllers",
		"grep -qw cpu /sys/fs/cgroup/cgroup.subtree_control",
		"for cpu in 0 1 2 3; do taskset -c $cpu true; done",
		"printf 'kernel=%s\\narch=%s\\nubuntu=%s\\n' $(uname -r) $(uname -m) \"$PRETTY_NAME\"",
	}, "\n")
	output, err := r.guest("bash", "-lc", script)
	if err != nil {
		return fmt.Errorf("verify guest kernel, architecture or cgroups: %w\n%s", err, output)
	}
	values := parseKeyValues(output)
	r.report.Environment.Kernel = values["kernel"]
	r.report.Environment.Arch = values["arch"]
	r.report.Environment.Ubuntu = strings.TrimPrefix(values["ubuntu"], "Ubuntu ")
	wantArch := "x86_64"
	if runtime.GOARCH == "arm64" {
		wantArch = "aarch64"
	}
	if r.report.Environment.Arch != wantArch ||
		!strings.Contains(r.report.Environment.Ubuntu, "24.04") {
		return fmt.Errorf("unexpected guest: %q %q", values["ubuntu"], values["arch"])
	}
	r.guestReady = true
	r.t.Logf("guest verified: %s, %s, kernel %s", values["ubuntu"],
		values["arch"], values["kernel"])
	return nil
}

func (r *e2eRunner) clearLabFiles() error {
	if _, err := r.guest("sudo", "mkdir", "-p", guestLogDirectory); err != nil {
		return err
	}
	_, err := r.guest("sudo", "rm", "-f",
		guestLabDirectory+"/traces.json", guestLabDirectory+"/metrics.json",
		guestLabDirectory+"/profiles.json", guestLabDirectory+"/server.log",
		guestLabDirectory+"/client-lab.log", guestLogPath)
	return err
}

func (r *e2eRunner) createCPUGroup() error {
	active, err := r.guest("sudo", "systemctl", "is-active", cpuGroupUnit)
	if err == nil && strings.TrimSpace(active) == "active" {
		return fmt.Errorf("refusing already active slice %s", cpuGroupUnit)
	}
	if _, err := r.guest("sudo", "systemctl", "start", cpuGroupUnit); err != nil {
		return fmt.Errorf("start shared CPU slice: %w", err)
	}
	r.cpuGroupCreated = true
	quota := fmt.Sprintf("%d%%", cpuQuotaUS*100/cpuPeriodUS)
	if _, err := r.guest("sudo", "systemctl", "set-property", "--runtime",
		cpuGroupUnit, "CPUQuota="+quota); err != nil {
		return fmt.Errorf("set shared CPU quota: %w", err)
	}
	group, err := r.guest("sudo", "systemctl", "show", "-p", "ControlGroup",
		"--value", cpuGroupUnit)
	if err != nil {
		return err
	}
	group = strings.TrimSpace(group)
	if group == "" || !strings.HasPrefix(group, "/") {
		return fmt.Errorf("invalid systemd cgroup path %q", group)
	}
	r.cpuGroupPath = "/sys/fs/cgroup" + group
	actual, err := r.guest("cat", r.cpuGroupPath+"/cpu.max")
	if err != nil {
		return err
	}
	want := fmt.Sprintf("%d %d", cpuQuotaUS, cpuPeriodUS)
	if strings.TrimSpace(actual) != want {
		return fmt.Errorf("cpu.max=%q, want %s", strings.TrimSpace(actual), want)
	}
	r.t.Logf("checkout-api and Fluent Bit share %s cpu.max=%s",
		group, want)
	return nil
}

func (r *e2eRunner) verifyInCPUGroup(id processIdentity, cpu int) error {
	if err := r.verifyProcessIdentity(id); err != nil {
		return err
	}
	group, err := r.guest("cat", fmt.Sprintf("/proc/%d/cgroup", id.PID))
	if err != nil {
		return err
	}
	if !strings.Contains(group, strings.TrimPrefix(r.cpuGroupPath,
		"/sys/fs/cgroup")+"/") {
		return fmt.Errorf("PID %d is outside shared cgroup: %s", id.PID, group)
	}
	return r.verifyAffinity(id.PID, cpu)
}

func (r *e2eRunner) verifyOutsideCPUGroup(id processIdentity, cpu int) error {
	if err := r.verifyProcessIdentity(id); err != nil {
		return err
	}
	group, err := r.guest("cat", fmt.Sprintf("/proc/%d/cgroup", id.PID))
	if err != nil {
		return err
	}
	if strings.Contains(group, "/host-contention-lab.slice") {
		return fmt.Errorf("PID %d is inside the limited cgroup", id.PID)
	}
	return r.verifyAffinity(id.PID, cpu)
}

func (r *e2eRunner) verifyAffinity(pid, cpu int) error {
	affinity, err := r.guest("taskset", "-pc", strconv.Itoa(pid))
	if err != nil || !strings.Contains(affinity,
		fmt.Sprintf("current affinity list: %d", cpu)) {
		return fmt.Errorf("PID %d affinity is not CPU %d: %s (%v)",
			pid, cpu, affinity, err)
	}
	return nil
}

func (r *e2eRunner) readCPUGroupStats() (cpuGroupStats, error) {
	output, err := r.guest("cat", r.cpuGroupPath+"/cpu.stat")
	if err != nil {
		return cpuGroupStats{}, err
	}
	return parseCPUGroupStats(output)
}

func (r *e2eRunner) removeCPUGroup() error {
	if !r.cpuGroupCreated {
		return nil
	}
	members, err := r.guest("cat", r.cpuGroupPath+"/cgroup.procs")
	if err != nil {
		return err
	}
	if strings.TrimSpace(members) != "" {
		return fmt.Errorf("refuse to stop populated slice: %s",
			strings.TrimSpace(members))
	}
	if _, err := r.guest("sudo", "systemctl", "stop", cpuGroupUnit); err != nil {
		return fmt.Errorf("stop experiment slice: %w", err)
	}
	if _, err := r.guest("sudo", "systemctl", "revert", cpuGroupUnit); err != nil {
		return fmt.Errorf("reset experiment slice: %w", err)
	}
	r.cpuGroupCreated = false
	r.cpuGroupPath = ""
	return nil
}

func (r *e2eRunner) verifyComponents() error {
	for _, path := range []string{guestPlainBinary, guestServerBinary,
		guestFluentBit010, guestFluentBit011, guestBaselineConfig,
		guestIncidentConfig, guestParserConfig} {
		if _, err := r.guest("test", "-r", path); err != nil {
			return fmt.Errorf("guest component %s is missing: %w", path, err)
		}
	}
	for _, unit := range []string{collectorUnit, profilerUnit, fluentBitUnit,
		serverUnit} {
		state, err := r.guest("sudo", "systemctl", "show", "-p", "LoadState",
			"--value", unit)
		if err != nil {
			return err
		}
		if strings.TrimSpace(state) == "not-found" {
			continue
		}
		pid, _ := r.unitMainPID(unit)
		if pid != 0 {
			return fmt.Errorf("refusing active unit %s with PID %d", unit, pid)
		}
		fragment, _ := r.guest("sudo", "systemctl", "show", "-p", "FragmentPath",
			"--value", unit)
		if strings.TrimSpace(fragment) != "/run/systemd/transient/"+unit {
			return fmt.Errorf("refusing unrelated unit %s from %s", unit,
				strings.TrimSpace(fragment))
		}
		_, _ = r.guest("sudo", "systemctl", "reset-failed", unit)
	}
	collector, err := r.guest("/usr/local/bin/otelcol-contrib", "--version")
	if err != nil || !strings.Contains(collector, "0.164.0") {
		return fmt.Errorf("unexpected Collector binary: %s (%v)", collector, err)
	}
	profiler, err := r.guest("/usr/local/bin/otelcol-ebpf-profiler", "--version")
	if err != nil || !strings.Contains(profiler, "0.164.0") {
		return fmt.Errorf("unexpected profiler binary: %s (%v)", profiler, err)
	}
	r.report.Environment.Collector = lastField(collector)
	r.report.Environment.Profiler = lastField(profiler)
	for version, path := range map[string]string{
		"4.0.10": guestFluentBit010,
		"4.0.11": guestFluentBit011,
	} {
		output, err := r.guest(path, "--version")
		if err != nil || !strings.Contains(output, "v"+version) {
			return fmt.Errorf("unexpected Fluent Bit %s binary: %s (%v)",
				version, output, err)
		}
		hashOutput, err := r.guest("sha256sum", path)
		if err != nil {
			return err
		}
		hash := firstField(hashOutput)
		elfPath := filepath.Join(r.tmp, "fluent-bit-"+version)
		if err := r.copyGuestFile(path, elfPath); err != nil {
			return fmt.Errorf("copy Fluent Bit ELF for symbol lookup: %w", err)
		}
		image, err := readELFImage(elfPath, path)
		if err != nil {
			return fmt.Errorf("read Fluent Bit %s ELF symbols: %w", version, err)
		}
		r.binarySHA[version] = hash
		r.elfImages[version] = image
	}
	if r.binarySHA["4.0.10"] == r.binarySHA["4.0.11"] {
		return errors.New("Fluent Bit remediation binaries have identical hashes")
	}
	return nil
}

func (r *e2eRunner) startTelemetry() error {
	r.servicesStarted = true
	for _, service := range []struct {
		unit string
		bin  string
		args []string
	}{
		{collectorUnit, "/usr/local/bin/otelcol-contrib",
			[]string{"--config=" + guestLabDirectory + "/otelcol.yaml"}},
		{profilerUnit, "/usr/local/bin/otelcol-ebpf-profiler",
			[]string{"--feature-gates=+service.profilesSupport",
				"--config=" + guestLabDirectory + "/profiler.yaml"}},
	} {
		unitName := strings.TrimSuffix(service.unit, ".service")
		args := []string{"sudo", "systemd-run", "--unit=" + unitName,
			"--property=Type=exec", "--property=Restart=no", service.bin}
		args = append(args, service.args...)
		output, err := r.guest(args...)
		if err != nil {
			return fmt.Errorf("start %s: %w: %s", service.unit, err, output)
		}
		if _, err := r.guest("sudo", "systemctl", "is-active", service.unit); err != nil {
			return fmt.Errorf("%s did not remain active: %w\n%s",
				service.unit, err, r.journal(service.unit))
		}
		pid, err := r.unitMainPID(service.unit)
		if err != nil {
			return err
		}
		if _, err := r.guest("sudo", "taskset", "-pc", strconv.Itoa(telemetryCPU),
			strconv.Itoa(pid)); err != nil {
			return fmt.Errorf("pin %s to CPU %d: %w", service.unit, telemetryCPU, err)
		}
		id, err := r.processIdentity(pid)
		if err != nil {
			return err
		}
		if err := r.verifyOutsideCPUGroup(id, telemetryCPU); err != nil {
			return fmt.Errorf("telemetry placement: %w", err)
		}
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := r.guest("curl", "--fail", "--silent",
			"http://127.0.0.1:13133/"); err == nil {
			return nil
		}
		if err := r.sleep(250 * time.Millisecond); err != nil {
			return err
		}
	}
	return fmt.Errorf("Collector health check failed: %s", r.journal(collectorUnit))
}

func (r *e2eRunner) verifyHostmetrics() error {
	deadline := time.Now().Add(10 * time.Second)
	path := filepath.Join(r.tmp, "hostmetrics-preflight.json")
	for time.Now().Before(deadline) {
		if err := r.copyGuestFile(guestLabDirectory+"/metrics.json", path); err == nil {
			data, readErr := os.ReadFile(path)
			if readErr == nil && strings.Contains(string(data), "process.cpu.time") &&
				strings.Contains(string(data), "system.cpu.time") {
				return nil
			}
		}
		if err := r.sleep(250 * time.Millisecond); err != nil {
			return err
		}
	}
	return fmt.Errorf("hostmetrics did not export process and system CPU metrics: %s",
		r.journal(collectorUnit))
}

func (r *e2eRunner) startUnit(unit, slice string, cpu int, binary string,
	env, args []string, logName string) (processIdentity, error) {
	command := []string{
		"sudo", "systemd-run", "--unit=" + strings.TrimSuffix(unit, ".service"),
		"--property=Type=exec", "--property=Restart=no",
		"--property=CPUAffinity=" + strconv.Itoa(cpu),
		"--property=WorkingDirectory=" + guestLabDirectory,
		"--property=StandardOutput=append:" + filepath.Join(guestLabDirectory, logName),
		"--property=StandardError=append:" + filepath.Join(guestLabDirectory, logName),
	}
	if slice != "" {
		command = append(command, "--slice="+slice)
	}
	for _, value := range env {
		command = append(command, "--setenv="+value)
	}
	command = append(command, binary)
	command = append(command, args...)
	output, err := r.guest(command...)
	if err != nil {
		return processIdentity{}, fmt.Errorf("start %s: %w: %s", unit, err, output)
	}
	stopOnError := func() {
		_, _ = r.guest("sudo", "systemctl", "stop", unit)
		_, _ = r.guest("sudo", "systemctl", "reset-failed", unit)
	}
	if _, err := r.guest("sudo", "systemctl", "is-active", unit); err != nil {
		journal := r.journal(unit)
		stopOnError()
		return processIdentity{}, fmt.Errorf("%s did not remain active: %w\n%s",
			unit, err, journal)
	}
	pid, err := r.unitMainPID(unit)
	if err != nil {
		stopOnError()
		return processIdentity{}, err
	}
	id, err := r.processIdentity(pid)
	if err != nil {
		stopOnError()
		return processIdentity{}, err
	}
	return id, nil
}

func (r *e2eRunner) startServer() error {
	env := []string{
		"OTEL_SERVICE_NAME=checkout-api",
		"OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318",
		"OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf",
		"OTEL_TRACES_EXPORTER=otlp",
		"OTEL_METRICS_EXPORTER=none",
		"OTEL_LOGS_EXPORTER=none",
		"OTEL_TRACES_SAMPLER=always_on",
		"OTEL_BSP_SCHEDULE_DELAY=200",
	}
	id, err := r.startUnit(serverUnit, cpuGroupUnit, serverCPU,
		guestServerBinary, env, []string{"-mode=server"}, "server.log")
	if err != nil {
		return err
	}
	r.server, r.serverStarted = id, true
	r.report.CheckoutAPI = id
	if err := r.verifyProcessName(id, "checkout-api"); err != nil {
		return err
	}
	if err := r.verifyInCPUGroup(id, serverCPU); err != nil {
		return err
	}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := r.guest("curl", "--fail", "--silent",
			"http://127.0.0.1:8080/work"); err == nil {
			if !strings.Contains(r.guestLog("server.log"),
				fmt.Sprintf("pid=%d", id.PID)) {
				return fmt.Errorf("checkout-api log PID does not match %d", id.PID)
			}
			return nil
		}
		if err := r.sleep(200 * time.Millisecond); err != nil {
			return err
		}
	}
	return fmt.Errorf("checkout-api did not become ready: %s", r.guestLog("server.log"))
}

func (r *e2eRunner) verifyTraceIngestion() error {
	deadline := time.Now().Add(20 * time.Second)
	path := filepath.Join(r.tmp, "trace-preflight.json")
	for time.Now().Before(deadline) {
		if err := r.copyGuestFile(guestLabDirectory+"/traces.json", path); err == nil {
			count, parseErr := parseTraces(path, 0, math.MaxInt64)
			if parseErr == nil && count > 0 {
				return nil
			}
		}
		if err := r.sleep(250 * time.Millisecond); err != nil {
			return err
		}
	}
	return fmt.Errorf("no checkout-api HTTP span reached OTLP: %s", r.journal(collectorUnit))
}

func (r *e2eRunner) verifyProfiler() (resultErr error) {
	if err := r.prepareLogFile(); err != nil {
		return err
	}
	start := r.guestNowNS()
	id, err := r.startFluentBit("4.0.11", guestIncidentConfig, false)
	if err != nil {
		return err
	}
	defer func() {
		if err := r.stopFluentBit(); resultErr == nil && err != nil {
			resultErr = err
		}
	}()
	if err := r.generateInput(3000, 500, logSeed); err != nil {
		return err
	}
	if _, err := r.waitForPipeline(3000, 15*time.Second); err != nil {
		return fmt.Errorf("Fluent Bit preflight did not route logs: %w", err)
	}
	if err := r.sleep(2 * time.Second); err != nil {
		return err
	}
	end := r.guestNowNS()
	profilePath := filepath.Join(r.tmp, "profiler-preflight.json")
	if err := r.copyGuestFile(guestLabDirectory+"/profiles.json", profilePath); err != nil {
		return err
	}
	profile, err := parseProfiles(profilePath, id.PID, start, end,
		r.elfImages["4.0.11"])
	if err != nil {
		return err
	}
	if profile.Samples == 0 || profile.SymbolizedSamples == 0 {
		return fmt.Errorf("eBPF profiler did not capture a symbolized Fluent Bit sample for PID %d: %+v\n%s",
			id.PID, profile, r.journal(profilerUnit))
	}
	r.t.Logf("eBPF preflight: Fluent Bit PID %d, %d samples, %s",
		id.PID, profile.Samples, profile.Hotpath)
	return nil
}

func (r *e2eRunner) prepareLogFile() error {
	if _, err := r.guest("sudo", "mkdir", "-p", guestLogDirectory); err != nil {
		return err
	}
	_, err := r.guest("sudo", "sh", "-c", ": > "+shellQuote(guestLogPath))
	return err
}

func (r *e2eRunner) generateInput(records, rate int, seed uint64) error {
	id, err := r.startProcess(loadgenCPU, guestPlainBinary, nil,
		[]string{"-mode=loggen", "-path=" + guestLogPath,
			"-records=" + strconv.Itoa(records), "-rate=" + strconv.Itoa(rate),
			"-seed=" + strconv.FormatUint(seed, 10)}, "loggen.log")
	if err != nil {
		return err
	}
	r.loggen, r.loggenStarted = id, true
	if err := r.verifyOutsideCPUGroup(id, loadgenCPU); err != nil {
		return err
	}
	if err := r.waitGuestProcess(id, time.Duration(records/rate+10)*time.Second); err != nil {
		return fmt.Errorf("wait for log generator: %w\n%s", err, r.guestLog("loggen.log"))
	}
	r.loggenStarted = false
	input, err := parseLoggenResult(r.guestLog("loggen.log"))
	if err != nil {
		return err
	}
	if input.Records != records || input.Rate != rate || input.Seed != seed {
		return fmt.Errorf("loggen result differs from requested workload: %+v", input)
	}
	if r.report.Input.Records == 0 && records == logRecords {
		r.report.Input = input
	}
	return nil
}

func (r *e2eRunner) startFluentBit(version, config string,
	limited bool) (processIdentity, error) {
	if r.fluentStarted {
		if err := r.stopFluentBit(); err != nil {
			return processIdentity{}, err
		}
	}
	path := guestFluentBit010
	if version == "4.0.11" {
		path = guestFluentBit011
	} else if version != "4.0.10" {
		return processIdentity{}, fmt.Errorf("unsupported Fluent Bit version %q", version)
	}
	slice := ""
	if limited {
		slice = cpuGroupUnit
	}
	id, err := r.startUnit(fluentBitUnit, slice, fluentBitCPU, path, nil,
		[]string{"-c", config}, "fluent-bit.log")
	if err != nil {
		return processIdentity{}, fmt.Errorf("start Fluent Bit %s: %w", version, err)
	}
	r.fluentBit, r.fluentStarted = id, true
	if err := r.verifyProcessName(id, "fluent-bit"); err != nil {
		return processIdentity{}, err
	}
	exe, err := r.guest("sudo", "readlink", "-f",
		fmt.Sprintf("/proc/%d/exe", id.PID))
	if err != nil || strings.TrimSpace(exe) != path {
		return processIdentity{}, fmt.Errorf("Fluent Bit PID %d executable is %q, want %q (%v)",
			id.PID, strings.TrimSpace(exe), path, err)
	}
	if limited {
		if err := r.verifyInCPUGroup(id, fluentBitCPU); err != nil {
			return processIdentity{}, err
		}
	} else if err := r.verifyOutsideCPUGroup(id, fluentBitCPU); err != nil {
		return processIdentity{}, err
	}
	return id, nil
}

func (r *e2eRunner) stopFluentBit() error {
	if !r.fluentStarted {
		return nil
	}
	output, err := r.guest("sudo", "systemctl", "stop", fluentBitUnit)
	if err != nil {
		return fmt.Errorf("stop Fluent Bit: %w: %s\n%s",
			err, output, r.journal(fluentBitUnit))
	}
	_, _ = r.guest("sudo", "systemctl", "reset-failed", fluentBitUnit)
	r.fluentStarted = false
	return nil
}

func (r *e2eRunner) startLogGenerator(records, rate int,
	seed uint64) (processIdentity, error) {
	id, err := r.startProcess(loadgenCPU, guestPlainBinary, nil,
		[]string{"-mode=loggen", "-path=" + guestLogPath,
			"-records=" + strconv.Itoa(records), "-rate=" + strconv.Itoa(rate),
			"-seed=" + strconv.FormatUint(seed, 10)}, "loggen.log")
	if err != nil {
		return processIdentity{}, err
	}
	r.loggen, r.loggenStarted = id, true
	if err := r.verifyOutsideCPUGroup(id, loadgenCPU); err != nil {
		return processIdentity{}, err
	}
	return id, nil
}

func (r *e2eRunner) waitForPipeline(minimum int64,
	timeout time.Duration) (pipelineMetrics, error) {
	deadline := time.Now().Add(timeout)
	var last pipelineMetrics
	var lastErr error
	for time.Now().Before(deadline) {
		last, lastErr = r.readFluentBitMetrics()
		if lastErr == nil && last.OutputRecords >= minimum {
			return last, nil
		}
		if err := r.sleep(250 * time.Millisecond); err != nil {
			return last, err
		}
	}
	return last, fmt.Errorf("Fluent Bit output has %d records, want at least %d: %v",
		last.OutputRecords, minimum, lastErr)
}

func (r *e2eRunner) readFluentBitMetrics() (pipelineMetrics, error) {
	output, err := r.guest("curl", "--fail", "--silent",
		"http://127.0.0.1:2020/api/v1/metrics")
	if err != nil {
		return pipelineMetrics{}, fmt.Errorf("read Fluent Bit metrics: %w", err)
	}
	return parseFluentBitMetrics(output)
}

func (r *e2eRunner) runPhase(name, version, config string) (*phaseReport, error) {
	if err := r.stopFluentBit(); err != nil {
		return nil, err
	}
	if err := r.prepareLogFile(); err != nil {
		return nil, err
	}
	id, err := r.startFluentBit(version, config, true)
	if err != nil {
		return nil, err
	}
	phaseStart := time.Now()
	loggenID, err := r.startLogGenerator(logRecords, logRate, logSeed)
	if err != nil {
		return nil, err
	}
	if _, err := r.waitForPipeline(1, 15*time.Second); err != nil {
		return nil, err
	}
	if remaining := time.Until(phaseStart.Add(warmupDuration)); remaining > 0 {
		if err := r.sleep(remaining); err != nil {
			return nil, err
		}
	}
	before, err := r.readCPUGroupStats()
	if err != nil {
		return nil, err
	}
	if err := r.verifyProcessIdentity(r.server); err != nil {
		return nil, fmt.Errorf("checkout-api identity changed: %w", err)
	}
	logName := "client-" + name + ".log"
	clientID, err := r.startProcess(loadgenCPU, guestPlainBinary, nil,
		[]string{"-mode=client", "-duration=" + scenarioDuration.String(),
			"-rate=" + strconv.Itoa(scenarioRate)}, logName)
	if err != nil {
		return nil, err
	}
	r.client, r.clientStarted = clientID, true
	if err := r.verifyOutsideCPUGroup(clientID, loadgenCPU); err != nil {
		return nil, err
	}
	if err := r.waitGuestProcess(clientID, scenarioDuration+20*time.Second); err != nil {
		return nil, fmt.Errorf("wait for %s client: %w\n%s", name, err,
			r.guestLog(logName))
	}
	r.clientStarted = false
	after, err := r.readCPUGroupStats()
	if err != nil {
		return nil, err
	}
	clientLog := r.guestLog(logName)
	http, startNS, endNS, err := parseClientLog(clientLog)
	if err != nil {
		return nil, fmt.Errorf("parse %s client measurements: %w", name, err)
	}
	if err := r.waitGuestProcess(loggenID, 10*time.Second); err != nil {
		return nil, fmt.Errorf("wait for %s log generator: %w\n%s",
			name, err, r.guestLog("loggen.log"))
	}
	r.loggenStarted = false
	input, err := parseLoggenResult(r.guestLog("loggen.log"))
	if err != nil {
		return nil, err
	}
	if input.Seed != logSeed || input.Rate != logRate || input.Records != logRecords {
		return nil, fmt.Errorf("%s input workload differs: %+v", name, input)
	}
	if r.report.Input.Records == 0 {
		r.report.Input = input
	} else if input != r.report.Input {
		return nil, fmt.Errorf("%s input content differs from earlier phase", name)
	}
	pipeline, err := r.waitForPipeline(logRecords, 10*time.Second)
	if err != nil {
		return nil, fmt.Errorf("%s pipeline did not emit the complete input: %w", name, err)
	}
	if pipeline.OutputRecords != logRecords {
		return nil, fmt.Errorf("%s output records=%d, want %d", name,
			pipeline.OutputRecords, logRecords)
	}
	if err := r.verifyProcessIdentity(r.server); err != nil {
		return nil, fmt.Errorf("checkout-api identity changed during %s: %w", name, err)
	}
	if err := r.verifyProcessIdentity(id); err != nil {
		return nil, fmt.Errorf("Fluent Bit identity changed during %s: %w", name, err)
	}
	if err := r.sleep(time.Second); err != nil {
		return nil, err
	}
	metricsPath := filepath.Join(r.tmp, name+"-metrics.json")
	profilesPath := filepath.Join(r.tmp, name+"-profiles.json")
	tracesPath := filepath.Join(r.tmp, name+"-traces.json")
	for source, destination := range map[string]string{
		guestLabDirectory + "/metrics.json":  metricsPath,
		guestLabDirectory + "/profiles.json": profilesPath,
		guestLabDirectory + "/traces.json":   tracesPath,
	} {
		if err := r.copyGuestFile(source, destination); err != nil {
			return nil, fmt.Errorf("copy %s OTLP data: %w", name, err)
		}
	}
	agentCPU, err := parseProcessCPU(metricsPath, id.PID, startNS, endNS)
	if err != nil {
		return nil, fmt.Errorf("parse Fluent Bit process.cpu.time: %w", err)
	}
	window := time.Duration(endNS - startNS)
	if window <= 0 {
		return nil, errors.New("client returned invalid measurement window")
	}
	agentCPU.Cores = agentCPU.Seconds / window.Seconds()
	applicationCPU, err := parseProcessCPU(metricsPath, r.server.PID,
		startNS, endNS)
	if err != nil {
		return nil, fmt.Errorf("parse checkout-api process.cpu.time: %w", err)
	}
	applicationCPU.Cores = applicationCPU.Seconds / window.Seconds()
	profile, err := parseProfiles(profilesPath, id.PID, startNS, endNS,
		r.elfImages[version])
	if err != nil {
		return nil, fmt.Errorf("parse Fluent Bit CPU profiles: %w", err)
	}
	spans, err := parseTraces(tracesPath, startNS, endNS)
	if err != nil {
		return nil, err
	}
	http.Spans = spans
	if err := r.verifyProcessIdentity(r.server); err != nil {
		return nil, err
	}
	configHash, err := r.sha256GuestFile(config)
	if err != nil {
		return nil, err
	}
	phase := &phaseReport{
		FluentBit: fluentBitReport{
			Version: version, PID: id.PID, StartTicks: id.StartTicks,
			SHA256: r.binarySHA[version],
		},
		ConfigSHA256: configHash,
		Window: [2]string{
			time.Unix(0, startNS).UTC().Format(time.RFC3339Nano),
			time.Unix(0, endNS).UTC().Format(time.RFC3339Nano),
		},
		HTTP: http, AgentCPU: agentCPU, ApplicationCPU: applicationCPU,
		Cgroup: subtractCPUGroupStats(before, after), Pipeline: pipeline,
		Profile: profile, startNS: startNS, endNS: endNS,
	}
	if err := r.stopFluentBit(); err != nil {
		return phase, err
	}
	return phase, nil
}

func (r *e2eRunner) startProcess(cpu int, binary string, env, args []string,
	logName string) (processIdentity, error) {
	fields := []string{"taskset", "-c", strconv.Itoa(cpu)}
	if len(env) != 0 {
		fields = append(fields, "env")
		fields = append(fields, env...)
	}
	fields = append(fields, binary)
	fields = append(fields, args...)
	command := make([]string, len(fields))
	for i, field := range fields {
		command[i] = shellQuote(field)
	}
	logPath := filepath.Join(guestLabDirectory, logName)
	script := "cd " + shellQuote(guestLabDirectory) + " || exit 1; " +
		strings.Join(command, " ") + " > " + shellQuote(logPath) +
		" 2>&1 < /dev/null & echo $!"
	output, err := r.guest("sudo", "sh", "-c", script)
	if err != nil {
		return processIdentity{}, fmt.Errorf("start guest process %s: %w: %s",
			binary, err, output)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(output))
	if err != nil || pid <= 0 {
		return processIdentity{}, fmt.Errorf("invalid guest PID for %s: %q", binary, output)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		id, err := r.processIdentity(pid)
		if err == nil {
			return id, nil
		}
		if err := r.sleep(100 * time.Millisecond); err != nil {
			return processIdentity{}, err
		}
	}
	return processIdentity{}, fmt.Errorf("process %s PID %d did not start", binary, pid)
}

func (r *e2eRunner) waitGuestProcess(id processIdentity,
	timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		current, err := r.processIdentity(id.PID)
		if err != nil || current.StartTicks != id.StartTicks || current.State == "Z" {
			if _, guestErr := r.guest("true"); guestErr != nil {
				return fmt.Errorf("Lima guest became unavailable: %w", guestErr)
			}
			return nil
		}
		if err := r.sleep(250 * time.Millisecond); err != nil {
			return err
		}
	}
	return fmt.Errorf("PID %d did not exit within %s", id.PID, timeout)
}

func (r *e2eRunner) stopProcess(id processIdentity) error {
	if id.PID <= 0 || r.verifyProcessIdentity(id) != nil {
		return nil
	}
	_, _ = r.guest("sudo", "kill", "-TERM", strconv.Itoa(id.PID))
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		current, err := r.processIdentity(id.PID)
		if err != nil || current.StartTicks != id.StartTicks || current.State == "Z" {
			return nil
		}
		if err := r.sleep(100 * time.Millisecond); err != nil {
			return err
		}
	}
	_, _ = r.guest("sudo", "kill", "-KILL", strconv.Itoa(id.PID))
	return fmt.Errorf("guest process PID %d ignored SIGTERM", id.PID)
}

func (r *e2eRunner) stopServer() error {
	if !r.serverStarted {
		return nil
	}
	output, err := r.guest("sudo", "systemctl", "stop", serverUnit)
	if err != nil {
		return fmt.Errorf("stop checkout-api: %w: %s\n%s",
			err, output, r.journal(serverUnit))
	}
	_, _ = r.guest("sudo", "systemctl", "reset-failed", serverUnit)
	r.serverStarted = false
	return nil
}

func (r *e2eRunner) stopTelemetry() error {
	if !r.servicesStarted {
		return nil
	}
	var failures []string
	for _, unit := range []string{collectorUnit, profilerUnit} {
		state, err := r.guest("sudo", "systemctl", "show", "-p", "LoadState",
			"--value", unit)
		if err != nil {
			failures = append(failures, err.Error())
			continue
		}
		if strings.TrimSpace(state) == "not-found" {
			continue
		}
		if _, err := r.guest("sudo", "systemctl", "stop", unit); err != nil {
			failures = append(failures, err.Error())
		}
		_, _ = r.guest("sudo", "systemctl", "reset-failed", unit)
	}
	r.servicesStarted = false
	if len(failures) != 0 {
		return fmt.Errorf("stop OpenTelemetry services: %s", strings.Join(failures, "; "))
	}
	return nil
}

func (r *e2eRunner) unitMainPID(unit string) (int, error) {
	output, err := r.guest("sudo", "systemctl", "show", "-p", "MainPID",
		"--value", unit)
	if err != nil {
		return 0, fmt.Errorf("get MainPID for %s: %w", unit, err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(output))
	if err != nil || pid <= 0 {
		return 0, fmt.Errorf("%s has invalid MainPID %q", unit, output)
	}
	return pid, nil
}

func (r *e2eRunner) processIdentity(pid int) (processIdentity, error) {
	output, err := r.guest("cat", fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return processIdentity{}, err
	}
	end := strings.LastIndex(output, ")")
	if end < 0 || end+1 >= len(output) {
		return processIdentity{}, fmt.Errorf("malformed /proc/%d/stat", pid)
	}
	fields := strings.Fields(output[end+1:])
	if len(fields) <= 19 {
		return processIdentity{}, fmt.Errorf("short /proc/%d/stat", pid)
	}
	start, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil {
		return processIdentity{}, err
	}
	return processIdentity{PID: pid, StartTicks: start, State: fields[0]}, nil
}

func (r *e2eRunner) verifyProcessIdentity(id processIdentity) error {
	current, err := r.processIdentity(id.PID)
	if err != nil {
		return fmt.Errorf("process PID %d disappeared: %w", id.PID, err)
	}
	if current.StartTicks != id.StartTicks {
		return fmt.Errorf("PID %d was reused: start ticks %d -> %d",
			id.PID, id.StartTicks, current.StartTicks)
	}
	return nil
}

func (r *e2eRunner) verifyProcessName(id processIdentity, want string) error {
	if err := r.verifyProcessIdentity(id); err != nil {
		return err
	}
	name, err := r.guest("cat", fmt.Sprintf("/proc/%d/comm", id.PID))
	if err != nil {
		return err
	}
	if strings.TrimSpace(name) != want {
		return fmt.Errorf("PID %d is %q, want %q", id.PID,
			strings.TrimSpace(name), want)
	}
	return nil
}

func (r *e2eRunner) guestNowNS() int64 {
	output, err := r.guest("date", "+%s%N")
	if err != nil {
		return 0
	}
	value, _ := strconv.ParseInt(strings.TrimSpace(output), 10, 64)
	return value
}

func (r *e2eRunner) guest(args ...string) (string, error) {
	command := append([]string{"shell", e2eInstance, "--"}, args...)
	return commandOutput(r.ctx, "limactl", command...)
}

func (r *e2eRunner) guestLog(name string) string {
	output, _ := r.guest("sudo", "cat", filepath.Join(guestLabDirectory, name))
	return output
}

func (r *e2eRunner) copyGuestFile(source, destination string) error {
	command := exec.CommandContext(r.ctx, "limactl", "copy",
		e2eInstance+":"+source, destination)
	output, err := command.CombinedOutput()
	if err != nil {
		return fmt.Errorf("limactl copy %s: %w: %s", source, err,
			strings.TrimSpace(string(output)))
	}
	return nil
}

func (r *e2eRunner) journal(unit string) string {
	output, _ := r.guest("sudo", "journalctl", "-u", unit, "--no-pager", "-n", "80")
	return output
}

func (r *e2eRunner) sleep(delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-r.ctx.Done():
		return r.ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (r *e2eRunner) sha256GuestFile(path string) (string, error) {
	output, err := r.guest("sha256sum", path)
	if err != nil {
		return "", err
	}
	hash := firstField(output)
	if len(hash) != sha256.Size*2 {
		return "", fmt.Errorf("invalid SHA-256 output for %s: %q", path, output)
	}
	return hash, nil
}

func (r *e2eRunner) cleanup() {
	if r.leaveRunning || !r.guestReady {
		return
	}
	r.resetContextForCleanup()
	if r.loggenStarted {
		if err := r.stopProcess(r.loggen); err != nil {
			r.t.Logf("cleanup log generator: %v", err)
		}
	}
	if r.clientStarted {
		if err := r.stopProcess(r.client); err != nil {
			r.t.Logf("cleanup HTTP client: %v", err)
		}
	}
	if err := r.stopFluentBit(); err != nil {
		r.t.Logf("cleanup Fluent Bit: %v", err)
	}
	if err := r.stopServer(); err != nil {
		r.t.Logf("cleanup checkout-api: %v", err)
	}
	if r.cpuGroupCreated {
		members, err := r.guest("cat", r.cpuGroupPath+"/cgroup.procs")
		if err == nil && strings.TrimSpace(members) != "" {
			for _, pid := range strings.Fields(members) {
				_, _ = r.guest("sudo", "kill", "-TERM", pid)
			}
			_ = r.sleep(time.Second)
			members, err = r.guest("cat", r.cpuGroupPath+"/cgroup.procs")
			if err == nil {
				for _, pid := range strings.Fields(members) {
					_, _ = r.guest("sudo", "kill", "-KILL", pid)
				}
			}
		}
		if err := r.removeCPUGroup(); err != nil {
			r.t.Logf("cleanup CPU slice: %v", err)
		}
	}
	if err := r.stopTelemetry(); err != nil {
		r.t.Logf("cleanup OpenTelemetry: %v", err)
	}
	_, _ = r.guest("sudo", "rm", "-rf", guestLabDirectory)
}

func (r *e2eRunner) resetContextForCleanup() {
	if r.ctx.Err() == nil {
		return
	}
	if r.cleanupCancel != nil {
		r.cleanupCancel()
	}
	r.ctx, r.cleanupCancel = context.WithTimeout(context.Background(), 2*time.Minute)
}

func commandOutput(ctx context.Context, name string, args ...string) (string, error) {
	command := exec.CommandContext(ctx, name, args...)
	output, err := command.CombinedOutput()
	if err != nil {
		return string(output), fmt.Errorf("%s %s: %w: %s", name,
			strings.Join(args, " "), err, strings.TrimSpace(string(output)))
	}
	return string(output), nil
}

func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\\''") + "'"
}

func parseCPUGroupStats(text string) (cpuGroupStats, error) {
	values := make(map[string]int64)
	for _, line := range strings.Split(text, "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		value, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			return cpuGroupStats{}, fmt.Errorf("parse cpu.stat %q: %w", line, err)
		}
		values[fields[0]] = value
	}
	var stats cpuGroupStats
	for name, target := range map[string]*int64{
		"usage_usec": &stats.UsageUsec, "user_usec": &stats.UserUsec,
		"system_usec": &stats.SystemUsec, "nr_periods": &stats.Periods,
		"nr_throttled":   &stats.Throttled,
		"throttled_usec": &stats.ThrottledUsec,
	} {
		value, ok := values[name]
		if !ok {
			return cpuGroupStats{}, fmt.Errorf("cpu.stat lacks %s", name)
		}
		*target = value
	}
	return stats, nil
}

func subtractCPUGroupStats(before, after cpuGroupStats) cpuGroupStats {
	return cpuGroupStats{
		UsageUsec:     after.UsageUsec - before.UsageUsec,
		UserUsec:      after.UserUsec - before.UserUsec,
		SystemUsec:    after.SystemUsec - before.SystemUsec,
		Periods:       after.Periods - before.Periods,
		Throttled:     after.Throttled - before.Throttled,
		ThrottledUsec: after.ThrottledUsec - before.ThrottledUsec,
	}
}

func parseClientLog(text string) (httpReport, int64, int64, error) {
	var result httpReport
	var start, end int64
	var inResult bool
	for _, line := range strings.Split(text, "\n") {
		fields := strings.Fields(line)
		for index := 0; index+2 < len(fields); index++ {
			if fields[index] == "phase=client_window" && fields[index+1] == "event=start" {
				start, _ = strconv.ParseInt(strings.TrimPrefix(fields[index+2], "unix_ns="), 10, 64)
			}
			if fields[index] == "phase=client_window" && fields[index+1] == "event=end" {
				end, _ = strconv.ParseInt(strings.TrimPrefix(fields[index+2], "unix_ns="), 10, 64)
			}
		}
		for _, field := range fields {
			if field == "phase=client_result" {
				inResult = true
				continue
			}
			if !inResult {
				continue
			}
			pair := strings.SplitN(field, "=", 2)
			if len(pair) != 2 {
				continue
			}
			switch pair[0] {
			case "requests":
				result.Requests, _ = strconv.Atoi(pair[1])
			case "errors":
				result.Errors, _ = strconv.Atoi(pair[1])
			case "generator_offered":
				result.Offered, _ = strconv.Atoi(pair[1])
			case "generator_started":
				result.Started, _ = strconv.Atoi(pair[1])
			case "generator_drops":
				result.Drops, _ = strconv.Atoi(pair[1])
			case "p95_ms":
				result.P95MS, _ = strconv.ParseFloat(pair[1], 64)
			}
		}
	}
	if start <= 0 || end <= start || result.Offered == 0 {
		return httpReport{}, 0, 0, errors.New("missing client result or valid measurement window")
	}
	return result, start, end, nil
}

func parseLoggenResult(text string) (inputReport, error) {
	var result inputReport
	found := false
	for _, line := range strings.Split(text, "\n") {
		fields := strings.Fields(line)
		for _, field := range fields {
			if field == "phase=loggen_result" {
				found = true
				continue
			}
			if !found {
				continue
			}
			pair := strings.SplitN(field, "=", 2)
			if len(pair) != 2 {
				continue
			}
			switch pair[0] {
			case "seed":
				result.Seed, _ = strconv.ParseUint(pair[1], 10, 64)
			case "rate":
				result.Rate, _ = strconv.Atoi(pair[1])
			case "records":
				result.Records, _ = strconv.Atoi(pair[1])
			case "bytes":
				result.Bytes, _ = strconv.ParseInt(pair[1], 10, 64)
			case "sha256":
				result.SHA256 = pair[1]
			}
		}
	}
	if result.Records == 0 || result.Bytes == 0 || len(result.SHA256) != 64 {
		return inputReport{}, errors.New("missing log generator summary")
	}
	return result, nil
}

func parseFluentBitMetrics(text string) (pipelineMetrics, error) {
	var root map[string]any
	if err := json.Unmarshal([]byte(text), &root); err != nil {
		return pipelineMetrics{}, fmt.Errorf("decode Fluent Bit metrics JSON: %w", err)
	}
	var result pipelineMetrics
	for name, value := range asMap(root["input"]) {
		component := asMap(value)
		records := integer(component["records"])
		lower := strings.ToLower(name)
		switch {
		case strings.HasPrefix(lower, "tail."):
			result.TailRecords += records
		case strings.Contains(lower, "emitter_for_rewrite_tag"),
			strings.Contains(lower, "lab_emitter"):
			result.EmitterRecords += records
		}
	}
	for _, value := range asMap(root["output"]) {
		result.OutputRecords += integer(asMap(value)["proc_records"])
	}
	if root["output"] == nil {
		return pipelineMetrics{}, errors.New("Fluent Bit metrics lack output counters")
	}
	return result, nil
}

func parseProcessCPU(path string, pid int, start, end int64) (cpuReport, error) {
	points := map[string][]processCPUPoint{"user": {}, "system": {}}
	err := scanJSONLines(path, func(root map[string]any) error {
		for _, rawResourceMetric := range asSlice(root["resourceMetrics"]) {
			resourceMetric := asMap(rawResourceMetric)
			attrs := otelAttributes(asMap(resourceMetric["resource"])["attributes"])
			if integer(attrs["process.pid"]) != int64(pid) {
				continue
			}
			for _, rawScope := range asSlice(resourceMetric["scopeMetrics"]) {
				for _, rawMetric := range asSlice(asMap(rawScope)["metrics"]) {
					metric := asMap(rawMetric)
					if metric["name"] != "process.cpu.time" {
						continue
					}
					for _, rawPoint := range asSlice(asMap(metric["sum"])["dataPoints"]) {
						point := asMap(rawPoint)
						state := stringValue(otelAttributes(point["attributes"])["state"])
						if state != "user" && state != "system" {
							continue
						}
						stamp := integer(point["timeUnixNano"])
						if stamp == 0 {
							return errors.New("process.cpu.time point has no timestamp")
						}
						value := numeric(point["asDouble"])
						if _, ok := point["asDouble"]; !ok {
							value = float64(integer(point["asInt"]))
						}
						points[state] = append(points[state], processCPUPoint{stamp, value})
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		return cpuReport{}, err
	}
	var result cpuReport
	for _, state := range []string{"user", "system"} {
		series := points[state]
		sort.Slice(series, func(i, j int) bool { return series[i].TimeNS < series[j].TimeNS })
		var before, latest *processCPUPoint
		for index := range series {
			point := &series[index]
			if point.TimeNS <= start {
				before = point
			}
			if point.TimeNS <= end {
				latest = point
			}
			if point.TimeNS >= start && point.TimeNS <= end {
				result.Points++
			}
		}
		if before == nil || latest == nil {
			return cpuReport{}, fmt.Errorf("%s process.cpu.time lacks points around window", state)
		}
		delta := latest.Value - before.Value
		if delta < 0 {
			return cpuReport{}, fmt.Errorf("%s process CPU counter decreased", state)
		}
		result.Seconds += delta
	}
	return result, nil
}

func parseProfiles(path string, pid int, start, end int64,
	image *elfImage) (profileReport, error) {
	report := profileReport{Folded: make(map[string]int)}
	hotpaths := make(map[string]int)
	err := scanJSONLines(path, func(root map[string]any) error {
		dictionary := asMap(root["dictionary"])
		stringsTable := asSlice(dictionary["stringTable"])
		functions := asSlice(dictionary["functionTable"])
		locations := asSlice(dictionary["locationTable"])
		stacks := asSlice(dictionary["stackTable"])
		mappings := asSlice(dictionary["mappingTable"])
		attributes := asSlice(dictionary["attributeTable"])
		for _, rawResourceProfile := range asSlice(root["resourceProfiles"]) {
			resourceProfile := asMap(rawResourceProfile)
			resource := asMap(resourceProfile["resource"])
			resourceAttrs := profileAttributes(asSlice(resource["attributes"]), stringsTable)
			if integer(resourceAttrs["process.pid"]) != int64(pid) {
				continue
			}
			processPath := stringValue(resourceAttrs["process.executable.path"])
			for _, rawScope := range asSlice(resourceProfile["scopeProfiles"]) {
				for _, rawProfile := range asSlice(asMap(rawScope)["profiles"]) {
					for _, rawSample := range asSlice(asMap(rawProfile)["samples"]) {
						sample := asMap(rawSample)
						for _, rawStamp := range asSlice(sample["timestampsUnixNano"]) {
							stamp := integer(rawStamp)
							if stamp < start || stamp > end {
								continue
							}
							report.Samples++
							stackIndex := int(integer(sample["stackIndex"]))
							if stackIndex < 0 || stackIndex >= len(stacks) {
								continue
							}
							stack := asMap(stacks[stackIndex])
							var frames []profileFrame
							symbolized, kernel, userspace := false, false, false
							for _, rawIndex := range asSlice(stack["locationIndices"]) {
								index := int(integer(rawIndex))
								if index < 0 || index >= len(locations) {
									continue
								}
								location := asMap(locations[index])
								mappingIndex := int(integer(location["mappingIndex"]))
								var mapping map[string]any
								filename := ""
								if mappingIndex >= 0 && mappingIndex < len(mappings) {
									mapping = asMap(mappings[mappingIndex])
									filename = profileString(stringsTable,
										mapping["filenameStrindex"])
								}
								name := profileFunctionName(location, functions, stringsTable)
								if name == "" && image != nil &&
									processPath == image.GuestPath &&
									filepath.Base(filename) == filepath.Base(image.GuestPath) {
									name = profileELFSymbol(location, image.GuestPath,
										mapping, stringsTable, image)
								}
								target := filepath.Base(strings.TrimSuffix(filename, " (deleted)")) ==
									"fluent-bit"
								resolved := name != "" && !strings.Contains(name, "+0x")
								if target && resolved {
									symbolized = true
								}
								if name == "" {
									name = profileAddressName(filename, mapping, location)
								}
								if strings.Contains(strings.ToLower(filename), "kernel") ||
									strings.Contains(filename, "vmlinux") {
									kernel = true
								} else if filename != "" {
									userspace = true
								}
								for _, rawAttrIndex := range asSlice(location["attributeIndices"]) {
									attrIndex := int(integer(rawAttrIndex))
									if attrIndex < 0 || attrIndex >= len(attributes) {
										continue
									}
									attr := asMap(attributes[attrIndex])
									if profileString(stringsTable, attr["keyStrindex"]) ==
										"profile.frame.type" {
										kind := strings.ToLower(profileValue(attr["value"], stringsTable))
										if strings.Contains(kind, "kernel") {
											kernel = true
										}
										if kind == "native" || kind == "user" || kind == "go" {
											userspace = true
										}
									}
								}
								frames = append(frames, profileFrame{
									Name: name, Target: target, Resolved: resolved,
								})
							}
							if symbolized {
								report.SymbolizedSamples++
							}
							if kernel {
								report.KernelSamples++
							}
							if userspace {
								report.UserspaceSamples++
							}
							if len(frames) == 0 {
								continue
							}
							if frames[0].Target && frames[0].Resolved {
								hotpaths[frames[0].Name]++
							}
							folded := make([]string, 0, len(frames))
							for i := len(frames) - 1; i >= 0; i-- {
								folded = append(folded, frames[i].Name)
							}
							report.Folded[strings.Join(folded, ";")]++
						}
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		return profileReport{}, err
	}
	if report.Samples > 0 {
		report.SymbolizedPercent = 100 * float64(report.SymbolizedSamples) /
			float64(report.Samples)
	}
	for name, samples := range hotpaths {
		if samples > report.HotpathSamples {
			report.Hotpath, report.HotpathSamples = name, samples
		}
	}
	return report, nil
}

type profileFrame struct {
	Name     string
	Target   bool
	Resolved bool
}

func profileFunctionName(location map[string]any, functions,
	stringsTable []any) string {
	for _, rawLine := range asSlice(location["lines"]) {
		line := asMap(rawLine)
		index := int(integer(line["functionIndex"]))
		if index < 0 || index >= len(functions) {
			continue
		}
		name := profileString(stringsTable, asMap(functions[index])["nameStrindex"])
		if name != "" && name != "[unknown]" {
			return name
		}
	}
	return ""
}

func profileAddressName(filename string, mapping, location map[string]any) string {
	base := filepath.Base(strings.TrimSuffix(filename, " (deleted)"))
	if base == "." || base == "" {
		base = "[unknown]"
	}
	address := uintValue(location["address"])
	start := uintValue(mapping["memoryStart"])
	offset := uintValue(mapping["fileOffset"])
	if address >= start && offset <= ^uint64(0)-(address-start) {
		return fmt.Sprintf("%s+0x%x", base, offset+address-start)
	}
	return fmt.Sprintf("%s+0x%x", base, address)
}

func readELFImage(path, guestPath string) (*elfImage, error) {
	file, err := elf.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	symbols, err := file.Symbols()
	if err != nil {
		return nil, err
	}
	image := &elfImage{GuestPath: guestPath, BuildID: elfBuildID(file)}
	for _, symbol := range symbols {
		if elf.ST_TYPE(symbol.Info) != elf.STT_FUNC || symbol.Size == 0 {
			continue
		}
		image.Functions = append(image.Functions, elfFunction{
			Start: symbol.Value, End: symbol.Value + symbol.Size, Name: symbol.Name,
		})
	}
	for _, program := range file.Progs {
		if program.Type == elf.PT_LOAD && program.Filesz > 0 {
			image.Loads = append(image.Loads, elfLoadSegment{
				Offset: program.Off, Vaddr: program.Vaddr, Filesz: program.Filesz,
			})
		}
	}
	if len(image.Functions) == 0 || len(image.Loads) == 0 {
		return nil, errors.New("ELF lacks function symbols or load segments")
	}
	sort.Slice(image.Functions, func(i, j int) bool {
		return image.Functions[i].Start < image.Functions[j].Start
	})
	return image, nil
}

func elfBuildID(file *elf.File) string {
	section := file.Section(".note.gnu.build-id")
	if section == nil {
		return ""
	}
	data, err := section.Data()
	if err != nil {
		return ""
	}
	for offset := 0; offset+12 <= len(data); {
		nameSize := int(file.ByteOrder.Uint32(data[offset:]))
		descSize := int(file.ByteOrder.Uint32(data[offset+4:]))
		typ := file.ByteOrder.Uint32(data[offset+8:])
		nameStart := offset + 12
		descStart := nameStart + ((nameSize + 3) &^ 3)
		descEnd := descStart + descSize
		if nameSize < 0 || descSize < 0 || descEnd > len(data) || descStart < nameStart {
			return ""
		}
		if typ == 3 && nameSize >= 3 && string(data[nameStart:nameStart+3]) == "GNU" {
			return hex.EncodeToString(data[descStart:descEnd])
		}
		offset = descEnd + (4-descSize%4)%4
	}
	return ""
}

func profileELFSymbol(location map[string]any, filename string,
	mapping map[string]any, stringsTable []any, image *elfImage) string {
	filename = strings.TrimSuffix(filename, " (deleted)")
	if image == nil || mapping == nil || filepath.Clean(filename) !=
		filepath.Clean(image.GuestPath) {
		return ""
	}
	if buildID := mappingBuildID(mapping, stringsTable); buildID != "" &&
		image.BuildID != "" && !strings.EqualFold(buildID, image.BuildID) {
		return ""
	}
	address := uintValue(location["address"])
	memoryStart := uintValue(mapping["memoryStart"])
	fileOffset := uintValue(mapping["fileOffset"])
	if address < memoryStart || fileOffset > ^uint64(0)-(address-memoryStart) {
		return ""
	}
	fileAddress := fileOffset + address - memoryStart
	pageSize := uint64(os.Getpagesize())
	if pageSize == 0 {
		return ""
	}
	for _, segment := range image.Loads {
		fileStart := segment.Offset &^ (pageSize - 1)
		virtualStart := segment.Vaddr &^ (pageSize - 1)
		fileEnd := segment.Offset + segment.Filesz
		fileEnd = (fileEnd + pageSize - 1) &^ (pageSize - 1)
		if fileAddress < fileStart || fileAddress >= fileEnd {
			continue
		}
		virtualAddress := virtualStart + fileAddress - fileStart
		for _, symbol := range image.Functions {
			if virtualAddress >= symbol.Start && virtualAddress < symbol.End {
				return symbol.Name
			}
		}
	}
	return ""
}

func mappingBuildID(mapping map[string]any, stringsTable []any) string {
	if index, ok := mapping["buildIdStrindex"]; ok {
		return profileString(stringsTable, index)
	}
	return stringValue(mapping["buildId"])
}

func parseTraces(path string, start, end int64) (int, error) {
	count := 0
	err := scanJSONLines(path, func(root map[string]any) error {
		for _, rawResourceSpans := range asSlice(root["resourceSpans"]) {
			resourceSpans := asMap(rawResourceSpans)
			attrs := otelAttributes(asMap(resourceSpans["resource"])["attributes"])
			if attrs["service.name"] != "checkout-api" {
				continue
			}
			for _, rawScope := range asSlice(resourceSpans["scopeSpans"]) {
				for _, rawSpan := range asSlice(asMap(rawScope)["spans"]) {
					span := asMap(rawSpan)
					stamp := integer(span["startTimeUnixNano"])
					if stamp < start || stamp > end || !isServerSpan(span["kind"]) {
						continue
					}
					spanAttrs := otelAttributes(span["attributes"])
					name := stringValue(span["name"])
					pathValue := strings.Join([]string{name,
						stringValue(spanAttrs["http.route"]),
						stringValue(spanAttrs["url.path"]),
						stringValue(spanAttrs["http.target"])}, " ")
					if strings.Contains(pathValue, "/work") {
						count++
					}
				}
			}
		}
		return nil
	})
	return count, err
}

func scanJSONLines(path string, visit func(map[string]any) error) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 64*1024), 64*1024*1024)
	line := 0
	for scanner.Scan() {
		line++
		var root map[string]any
		if err := json.Unmarshal(scanner.Bytes(), &root); err != nil {
			return fmt.Errorf("decode JSON line %d: %w", line, err)
		}
		if err := visit(root); err != nil {
			return fmt.Errorf("line %d: %w", line, err)
		}
	}
	return scanner.Err()
}

func asMap(value any) map[string]any {
	result, _ := value.(map[string]any)
	return result
}

func asSlice(value any) []any {
	result, _ := value.([]any)
	return result
}

func integer(value any) int64 {
	switch value := value.(type) {
	case float64:
		return int64(value)
	case int64:
		return value
	case int:
		return int64(value)
	case string:
		if number, err := strconv.ParseInt(value, 10, 64); err == nil {
			return number
		}
		number, _ := strconv.ParseInt(value, 0, 64)
		return number
	case map[string]any:
		for _, key := range []string{"intValue", "asInt", "value"} {
			if nested, ok := value[key]; ok {
				return integer(nested)
			}
		}
	}
	return 0
}

func uintValue(value any) uint64 {
	switch value := value.(type) {
	case float64:
		if value >= 0 {
			return uint64(value)
		}
	case int64:
		if value >= 0 {
			return uint64(value)
		}
	case string:
		if number, err := strconv.ParseUint(value, 10, 64); err == nil {
			return number
		}
		number, _ := strconv.ParseUint(value, 0, 64)
		return number
	}
	return 0
}

func numeric(value any) float64 {
	switch value := value.(type) {
	case float64:
		return value
	case int64:
		return float64(value)
	case string:
		parsed, _ := strconv.ParseFloat(value, 64)
		return parsed
	}
	return 0
}

func stringValue(value any) string {
	if text, ok := value.(string); ok {
		return text
	}
	return ""
}

func otelAttributes(value any) map[string]any {
	attrs := make(map[string]any)
	for _, raw := range asSlice(value) {
		item := asMap(raw)
		key := stringValue(item["key"])
		if key != "" {
			attrs[key] = anyValue(item["value"])
		}
	}
	return attrs
}

func anyValue(value any) any {
	object := asMap(value)
	for _, key := range []string{"stringValue", "intValue", "doubleValue", "boolValue"} {
		if raw, ok := object[key]; ok {
			switch key {
			case "intValue":
				return integer(raw)
			case "doubleValue":
				return numeric(raw)
			default:
				return raw
			}
		}
	}
	return nil
}

func profileAttributes(value, stringsTable []any) map[string]any {
	attrs := make(map[string]any)
	for _, raw := range asSlice(value) {
		item := asMap(raw)
		key := profileString(stringsTable, item["keyStrindex"])
		if key != "" {
			attrs[key] = profileValue(item["value"], stringsTable)
		}
	}
	return attrs
}

func profileString(table []any, rawIndex any) string {
	index := int(integer(rawIndex))
	if index < 0 || index >= len(table) {
		return ""
	}
	return stringValue(table[index])
}

func profileValue(raw any, stringsTable []any) string {
	value := asMap(raw)
	if text, ok := value["stringValue"].(string); ok {
		return text
	}
	if index, ok := value["stringValueStrindex"]; ok {
		return profileString(stringsTable, index)
	}
	if number, ok := value["intValue"]; ok {
		return strconv.FormatInt(integer(number), 10)
	}
	return ""
}

func isServerSpan(value any) bool {
	switch value := value.(type) {
	case float64:
		return value == 2
	case string:
		return value == "2" || strings.Contains(strings.ToUpper(value), "SERVER")
	}
	return false
}

func validLoad(phase *phaseReport) bool {
	if phase == nil {
		return false
	}
	expected := scenarioRate * int(scenarioDuration/time.Second)
	return phase.HTTP.Offered >= expected*99/100 &&
		phase.HTTP.Requests >= expected*98/100 &&
		phase.HTTP.Errors == 0 && phase.HTTP.Drops <= phase.HTTP.Offered/100 &&
		phase.HTTP.Spans >= phase.HTTP.Requests*9/10
}

func validateBaseline(baseline *phaseReport) error {
	if !validLoad(baseline) {
		return fmt.Errorf("baseline HTTP workload incomplete: %+v", baseline.HTTP)
	}
	if baseline.FluentBit.Version != "4.0.10" ||
		baseline.ConfigSHA256 == "" || baseline.Pipeline.OutputRecords != logRecords {
		return errors.New("baseline version, config, or routed input evidence is incomplete")
	}
	if baseline.AgentCPU.Cores >= 0.2 || baseline.Cgroup.Throttled > 10 ||
		baseline.HTTP.P95MS > 100 {
		return fmt.Errorf("baseline is not healthy: CPU %.3f cores, throttled %d/%d, p95 %.2fms",
			baseline.AgentCPU.Cores, baseline.Cgroup.Throttled,
			baseline.Cgroup.Periods, baseline.HTTP.P95MS)
	}
	return nil
}

func validateFault(baseline, fault *phaseReport) error {
	if !validLoad(fault) {
		return fmt.Errorf("fault HTTP workload incomplete: %+v", fault.HTTP)
	}
	if fault.FluentBit.Version != "4.0.10" ||
		fault.FluentBit.SHA256 != baseline.FluentBit.SHA256 {
		return errors.New("fault did not use the same Fluent Bit 4.0.10 binary as baseline")
	}
	if fault.ConfigSHA256 == baseline.ConfigSHA256 {
		return errors.New("fault config did not enable the threaded input condition")
	}
	if fault.Pipeline.OutputRecords != logRecords {
		return fmt.Errorf("fault pipeline emitted %d records, want %d",
			fault.Pipeline.OutputRecords, logRecords)
	}
	if fault.AgentCPU.Cores <= 0.4 || fault.AgentCPU.Cores <= baseline.AgentCPU.Cores*4 {
		return fmt.Errorf("Fluent Bit CPU did not exceed 0.4 cores and 4x baseline: baseline %.3f fault %.3f",
			baseline.AgentCPU.Cores, fault.AgentCPU.Cores)
	}
	if fault.Cgroup.Periods <= 0 || fault.Cgroup.Throttled*2 <= fault.Cgroup.Periods ||
		fault.Cgroup.ThrottledUsec < 100000 {
		return fmt.Errorf("cgroup throttling did not dominate fault window: %d/%d periods, %dus",
			fault.Cgroup.Throttled, fault.Cgroup.Periods,
			fault.Cgroup.ThrottledUsec)
	}
	threshold := math.Max(baseline.HTTP.P95MS*2, baseline.HTTP.P95MS+5)
	if fault.HTTP.P95MS < threshold {
		return fmt.Errorf("fault latency did not degrade enough: baseline p95 %.2fms fault %.2fms want >=%.2fms",
			baseline.HTTP.P95MS, fault.HTTP.P95MS, threshold)
	}
	if fault.Profile.Samples < profileSampleLimit ||
		fault.Profile.SymbolizedSamples < profileSampleLimit ||
		fault.Profile.HotpathSamples < profileSampleLimit ||
		fault.Profile.Hotpath == "" {
		return fmt.Errorf("fault lacks symbolized Fluent Bit hotpath samples: %+v",
			fault.Profile)
	}
	return nil
}

func evaluateE2EReport(report *e2eReport) error {
	base, fault, recovery := report.Baseline, report.Fault, report.Recovery
	if !validLoad(base) || !validLoad(fault) || !validLoad(recovery) {
		return errors.New("offered HTTP load or server spans were incomplete in a phase")
	}
	if base.FluentBit.Version != "4.0.10" || fault.FluentBit.Version != "4.0.10" ||
		recovery.FluentBit.Version != "4.0.11" {
		return errors.New("phase Fluent Bit versions do not match baseline/fault/recovery contract")
	}
	if fault.ConfigSHA256 != recovery.ConfigSHA256 {
		return errors.New("fault and recovery Fluent Bit configs differ")
	}
	if fault.FluentBit.SHA256 == recovery.FluentBit.SHA256 {
		return errors.New("upgrade did not change the Fluent Bit executable")
	}
	if sameProcessIdentity(base.FluentBitIdentity(), fault.FluentBitIdentity()) {
		return errors.New("fault did not restart Fluent Bit with the incident config")
	}
	if sameProcessIdentity(fault.FluentBitIdentity(), recovery.FluentBitIdentity()) {
		return errors.New("recovery did not restart Fluent Bit with a new process identity")
	}
	if report.CheckoutAPI.PID <= 0 || report.CheckoutAPI.StartTicks == 0 {
		return errors.New("checkout-api process identity was not captured")
	}
	if recovery.AgentCPU.Cores >= fault.AgentCPU.Cores*0.35 ||
		recovery.Cgroup.Throttled >= fault.Cgroup.Throttled/3 ||
		recovery.Cgroup.ThrottledUsec >= fault.Cgroup.ThrottledUsec/3 {
		return fmt.Errorf("CPU or throttling did not recover: fault %.3f cores %d/%dus, recovery %.3f cores %d/%dus",
			fault.AgentCPU.Cores, fault.Cgroup.Throttled,
			fault.Cgroup.ThrottledUsec, recovery.AgentCPU.Cores,
			recovery.Cgroup.Throttled, recovery.Cgroup.ThrottledUsec)
	}
	latencyLimit := math.Max(base.HTTP.P95MS*2, base.HTTP.P95MS+5)
	if recovery.HTTP.P95MS > latencyLimit {
		return fmt.Errorf("recovery p95 %.2fms remains above %.2fms", recovery.HTTP.P95MS, latencyLimit)
	}
	if recovery.Profile.HotpathSamples >= maxInt(profileSampleLimit,
		fault.Profile.HotpathSamples/4) {
		return fmt.Errorf("fault hotpath remains prominent after upgrade: %s %d -> %d samples",
			fault.Profile.Hotpath, fault.Profile.HotpathSamples,
			recovery.Profile.HotpathSamples)
	}
	return nil
}

func (phase *phaseReport) FluentBitIdentity() processIdentity {
	return processIdentity{PID: phase.FluentBit.PID, StartTicks: phase.FluentBit.StartTicks}
}

func sameProcessIdentity(a, b processIdentity) bool {
	return a.PID == b.PID && a.StartTicks == b.StartTicks
}

func writeReport(path string, report e2eReport) error {
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

func (r *e2eRunner) writeFlamegraph(path string) error {
	if r.report.Fault == nil || len(r.report.Fault.Profile.Folded) == 0 {
		return errors.New("fault profile has no folded CPU stacks")
	}
	keys := make([]string, 0, len(r.report.Fault.Profile.Folded))
	for stack := range r.report.Fault.Profile.Folded {
		keys = append(keys, stack)
	}
	sort.Strings(keys)
	foldedPath := filepath.Join(r.tmp, "fluent-bit-fault.folded")
	folded, err := os.Create(foldedPath)
	if err != nil {
		return err
	}
	for _, stack := range keys {
		if _, err := fmt.Fprintf(folded, "%s %d\n", stack,
			r.report.Fault.Profile.Folded[stack]); err != nil {
			_ = folded.Close()
			return err
		}
	}
	if err := folded.Close(); err != nil {
		return err
	}
	svg, err := os.Create(path)
	if err != nil {
		return err
	}
	command := exec.CommandContext(r.ctx, "perl", flameGraphScriptPath,
		"--title=Fluent Bit 4.0.10 fault CPU", "--countname=samples", foldedPath)
	command.Stdout = svg
	var stderr strings.Builder
	command.Stderr = &stderr
	runErr := command.Run()
	closeErr := svg.Close()
	if runErr != nil {
		_ = os.Remove(path)
		return fmt.Errorf("FlameGraph.pl: %w: %s", runErr, strings.TrimSpace(stderr.String()))
	}
	if closeErr != nil {
		_ = os.Remove(path)
		return closeErr
	}
	return nil
}

func printSummary(t *testing.T, report e2eReport) {
	t.Helper()
	fmt.Printf("\n%-9s %-8s %17s %14s %9s %8s %11s %s\n",
		"phase", "version", "CPU agent/app", "throttled", "p95_ms",
		"samples", "symbolized", "hotpath")
	for _, row := range []struct {
		name  string
		phase *phaseReport
	}{
		{"baseline", report.Baseline}, {"fault", report.Fault},
		{"recovery", report.Recovery},
	} {
		p := row.phase
		fmt.Printf("%-9s %-8s %7.3f/%-7.3f %6d/%-7d %9.2f %8d %10.1f%% %s\n",
			row.name, p.FluentBit.Version, p.AgentCPU.Cores,
			p.ApplicationCPU.Cores,
			p.Cgroup.Throttled, p.Cgroup.Periods, p.HTTP.P95MS,
			p.Profile.Samples, p.Profile.SymbolizedPercent, p.Profile.Hotpath)
	}
	t.Logf("HTTP load: %d requests/s; logs: %d records/s, sha256 %s",
		report.Config.RequestRate, report.Input.Rate, report.Input.SHA256)
	t.Log("The application PID remained stable. Only Fluent Bit changed during recovery.")
	t.Log("CPU flamegraph: flamegraph.svg")
}

func conciseError(err error) string {
	text := strings.Join(strings.Fields(err.Error()), " ")
	if len(text) > 500 {
		return text[:497] + "..."
	}
	return text
}

func parseKeyValues(text string) map[string]string {
	values := make(map[string]string)
	for _, line := range strings.Split(text, "\n") {
		pair := strings.SplitN(strings.TrimSpace(line), "=", 2)
		if len(pair) == 2 {
			values[pair[0]] = strings.Trim(pair[1], "\" ")
		}
	}
	return values
}

func firstLine(text string) string {
	if index := strings.IndexByte(text, '\n'); index >= 0 {
		return text[:index]
	}
	return text
}

func firstField(text string) string {
	fields := strings.Fields(text)
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}

func lastField(text string) string {
	fields := strings.Fields(firstLine(text))
	if len(fields) == 0 {
		return ""
	}
	return fields[len(fields)-1]
}

func versionAtLeast(current, minimum string) bool {
	parse := func(value string) ([]int, bool) {
		parts := strings.Split(value, ".")
		if len(parts) < 2 {
			return nil, false
		}
		version := make([]int, 3)
		for index := range version {
			if index >= len(parts) {
				break
			}
			number, err := strconv.Atoi(parts[index])
			if err != nil {
				return nil, false
			}
			version[index] = number
		}
		return version, true
	}
	got, ok := parse(current)
	if !ok {
		return false
	}
	want, ok := parse(minimum)
	if !ok {
		return false
	}
	for index := range got {
		if got[index] != want[index] {
			return got[index] > want[index]
		}
	}
	return true
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func TestParseCPUGroupStats(t *testing.T) {
	stats, err := parseCPUGroupStats("usage_usec 15\nuser_usec 10\nsystem_usec 5\n" +
		"nr_periods 3\nnr_throttled 2\nthrottled_usec 100\n")
	if err != nil {
		t.Fatal(err)
	}
	if stats.UsageUsec != 15 || stats.UserUsec != 10 || stats.SystemUsec != 5 ||
		stats.Periods != 3 || stats.Throttled != 2 || stats.ThrottledUsec != 100 {
		t.Fatalf("unexpected cgroup counters: %+v", stats)
	}
	if _, err := parseCPUGroupStats("usage_usec 1\n"); err == nil {
		t.Fatal("accepted incomplete cpu.stat")
	}
}

func TestParseFluentBitMetrics(t *testing.T) {
	metrics, err := parseFluentBitMetrics(`{"input":{"tail.0":{"records":8},` +
		`"emitter_for_rewrite_tag.lab_emitter":{"records":8}},` +
		`"output":{"null.0":{"proc_records":8}}}`)
	if err != nil {
		t.Fatal(err)
	}
	if metrics.TailRecords != 8 || metrics.EmitterRecords != 8 ||
		metrics.OutputRecords != 8 {
		t.Fatalf("unexpected Fluent Bit pipeline metrics: %+v", metrics)
	}
	if _, err := parseFluentBitMetrics(`{"input":{}}`); err == nil {
		t.Fatal("accepted metrics without output evidence")
	}
}

func TestParseProfilesUsesPIDAndWindow(t *testing.T) {
	root := map[string]any{
		"dictionary": map[string]any{
			"stringTable": []any{"", "process.pid", "fluent-bit",
				"mk_event_wait_2"},
			"mappingTable": []any{map[string]any{}, map[string]any{
				"filenameStrindex": 2, "memoryStart": "4096", "fileOffset": "0",
			}},
			"functionTable": []any{map[string]any{}, map[string]any{
				"nameStrindex": 3,
			}},
			"locationTable": []any{map[string]any{}, map[string]any{
				"mappingIndex": 1, "address": "4096",
				"lines": []any{map[string]any{"functionIndex": 1}},
			}},
			"stackTable": []any{map[string]any{}, map[string]any{
				"locationIndices": []any{1},
			}},
		},
		"resourceProfiles": []any{map[string]any{
			"resource": map[string]any{"attributes": []any{map[string]any{
				"keyStrindex": 1, "value": map[string]any{"intValue": "42"},
			}}},
			"scopeProfiles": []any{map[string]any{
				"profiles": []any{map[string]any{"samples": []any{map[string]any{
					"stackIndex":         1,
					"timestampsUnixNano": []any{"100", "200", "300"},
				}}}},
			}},
		}},
	}
	path := writeJSONFixture(t, root)
	profile, err := parseProfiles(path, 42, 150, 250,
		&elfImage{GuestPath: "/opt/fluent-bit/4.0.10/bin/fluent-bit"})
	if err != nil {
		t.Fatal(err)
	}
	if profile.Samples != 1 || profile.SymbolizedSamples != 1 ||
		profile.Hotpath != "mk_event_wait_2" || profile.HotpathSamples != 1 {
		t.Fatalf("PID/window profile selection failed: %+v", profile)
	}
}

func TestELFSymbolizationResolvesPIEMapping(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("ELF symbolization requires Linux")
	}
	cc, err := exec.LookPath("gcc")
	if err != nil {
		t.Skip("gcc is unavailable")
	}
	dir := t.TempDir()
	source := filepath.Join(dir, "symbol.c")
	binaryPath := filepath.Join(dir, "fluent-bit")
	if err := os.WriteFile(source, []byte("int knownHotpath(int x) { return x + 1; }\n"+
		"int main(void) { return knownHotpath(1); }\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	build := exec.Command(cc, "-O0", "-g", "-fno-inline", "-fPIE", "-pie",
		"-o", binaryPath, source)
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("compile ELF fixture: %v: %s", err, output)
	}
	image, err := readELFImage(binaryPath, "/opt/fluent-bit/4.0.10/bin/fluent-bit")
	if err != nil {
		t.Fatal(err)
	}
	var target elfFunction
	for _, function := range image.Functions {
		if function.Name == "knownHotpath" {
			target = function
			break
		}
	}
	if target.Name == "" {
		t.Fatal("compiled ELF has no knownHotpath symbol")
	}
	page := uint64(os.Getpagesize())
	for _, segment := range image.Loads {
		if target.Start < segment.Vaddr || target.Start >= segment.Vaddr+segment.Filesz {
			continue
		}
		fileOffset := segment.Offset + target.Start - segment.Vaddr
		mapOffset := segment.Offset &^ (page - 1)
		location := map[string]any{"address": strconv.FormatUint(
			4096+fileOffset-mapOffset, 10)}
		mapping := map[string]any{
			"memoryStart": "4096", "fileOffset": strconv.FormatUint(mapOffset, 10),
			"buildId": image.BuildID,
		}
		got := profileELFSymbol(location, image.GuestPath, mapping, nil, image)
		if got != "knownHotpath" {
			t.Fatalf("PIE ELF address resolved to %q", got)
		}
		return
	}
	t.Fatal("knownHotpath does not belong to a file-backed ELF segment")
}

func TestLoggenIsDeterministic(t *testing.T) {
	first := filepath.Join(t.TempDir(), "first.log")
	second := filepath.Join(t.TempDir(), "second.log")
	for _, path := range []string{first, second} {
		args := []string{"poc", "-mode=loggen", "-path=" + path,
			"-records=20", "-rate=1000", "-seed=12345"}
		if err := run(context.Background(), args); err != nil {
			t.Fatal(err)
		}
	}
	a, err := os.ReadFile(first)
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(second)
	if err != nil {
		t.Fatal(err)
	}
	if string(a) != string(b) || strings.Count(string(a), "\n") != 20 {
		t.Fatal("fixed log seed did not produce identical record bytes")
	}
}

func TestResultReportKeepsPhaseSummary(t *testing.T) {
	path := filepath.Join(t.TempDir(), "result.json")
	report := e2eReport{
		Experiment: "fluent-bit-host-cpu-contention",
		OK:         true,
		Time:       "2026-11-15T00:00:00Z",
		Baseline: &phaseReport{FluentBit: fluentBitReport{
			Version: "4.0.10",
		}},
		Diagnosis: &diagnosisReport{Process: "fluent-bit", Hotpath: "input_thread"},
	}
	if err := writeReport(path, report); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"experiment", "ok", "time", "baseline",
		"diagnosis"} {
		if _, ok := fields[field]; !ok {
			t.Errorf("result lacks %q", field)
		}
	}
	for _, field := range []string{"debug", "raw_profiles", "raw_metrics"} {
		if _, ok := fields[field]; ok {
			t.Errorf("result contains non-summary field %q", field)
		}
	}
}

func writeJSONFixture(t *testing.T, value any) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fixture.json")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.NewEncoder(file).Encode(value); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}
