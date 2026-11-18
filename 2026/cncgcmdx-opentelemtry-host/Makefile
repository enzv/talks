.DEFAULT_GOAL := all

.PHONY: all test clean lab

INSTANCE := otel-host-contention-lab
LIMA_VERSION := 2.1.4
QEMU_MIN_VERSION := 6.2.0
GO_VERSION := 1.26.10
OTELC_VERSION := 1.2.0
OTEL_VERSION := 0.164.0
IMAGE_RELEASE := 20261017
FLB_VERSION_OLD := 4.0.10
FLB_VERSION_FIXED := 4.0.11
FLB_OLD_SHA256 := 7d8b28b37ad54f60dc361ea1c98b52725f3b4a6b55ded6275d23499be9003f83
FLB_FIXED_SHA256 := f414023159b98e789760e69871ed738dbb55488d5c6134b338ae4fdf19478883
FLAMEGRAPH_COMMIT := 41fee1f99f9276008b7cd112fca19dc3ea84ac32
FLAMEGRAPH_SHA256 := 088f82e6848a4f12a56e1e8e8170ee6761fccf12e5615cd64630f6b087c99ea7
TMP_ROOT := /tmp/host-contention-poc
LIMA_CONFIG := $(TMP_ROOT)/lima.yaml
OTELCOL_CONFIG := $(TMP_ROOT)/otelcol.yaml
PROFILER_CONFIG := $(TMP_ROOT)/profiler.yaml
FLB_BASELINE_CONFIG := $(TMP_ROOT)/fluent-bit-baseline.yaml
FLB_INCIDENT_CONFIG := $(TMP_ROOT)/fluent-bit-incident.yaml
FLB_PARSER_CONFIG := $(TMP_ROOT)/parsers.conf
POC_LAB ?= 0
export GOTOOLCHAIN := go$(GO_VERSION)

HOST_ARCH := $(shell uname -m)
ifeq ($(HOST_ARCH),x86_64)
LIMA_ARCH := x86_64
OTEL_ARCH := amd64
IMAGE_URL := https://cloud-images.ubuntu.com/releases/noble/release-$(IMAGE_RELEASE)/ubuntu-24.04-server-cloudimg-amd64.img
IMAGE_SHA256 := 04e8f2461a16a44e78a370284471f29616cdd9baf1893df25807b71f985b6c94
OTELCOL_SHA256 := f0c1ce9f661399beb4a58b711924716e08ea70c3802db0715fcfde3cbbada2d4
PROFILER_SHA256 := 819677d666dd71504f3e3c24724111c7eaa4ed9f0b36e794bda13ce24098957d
else ifeq ($(HOST_ARCH),aarch64)
LIMA_ARCH := aarch64
OTEL_ARCH := arm64
IMAGE_URL := https://cloud-images.ubuntu.com/releases/noble/release-$(IMAGE_RELEASE)/ubuntu-24.04-server-cloudimg-arm64.img
IMAGE_SHA256 := 50e24e1fb79e89116e939d90aa7738f7af48c442fa1bc2510131e0b39c50348e
OTELCOL_SHA256 := 8bd4a7f443405522a2175cc1a8675f9e99cc047c7181b73461efd08efbba38d3
PROFILER_SHA256 := 1b8286d6a3c55a55046171c651d7171144f2a16b851ceefd5b0a66d90bbe781b
else
$(error This experiment requires native AMD64 or ARM64 Linux)
endif

OTELCOL_URL := https://github.com/open-telemetry/opentelemetry-collector-releases/releases/download/v$(OTEL_VERSION)/otelcol-contrib_$(OTEL_VERSION)_linux_$(OTEL_ARCH).tar.gz
PROFILER_URL := https://github.com/open-telemetry/opentelemetry-collector-releases/releases/download/v$(OTEL_VERSION)/otelcol-ebpf-profiler_$(OTEL_VERSION)_linux_$(OTEL_ARCH).tar.gz
FLB_OLD_URL := https://codeload.github.com/fluent/fluent-bit/tar.gz/refs/tags/v$(FLB_VERSION_OLD)
FLB_FIXED_URL := https://codeload.github.com/fluent/fluent-bit/tar.gz/refs/tags/v$(FLB_VERSION_FIXED)
FLB_CMAKE_OPTIONS = -DCMAKE_BUILD_TYPE=RelWithDebInfo -DCMAKE_EXE_LINKER_FLAGS="-Wl,--build-id=sha1" -DFLB_MINIMAL=On -DFLB_IPO=Off -DFLB_METRICS=On -DFLB_TLS=On -DFLB_HTTP_SERVER=On -DFLB_IN_TAIL=On -DFLB_IN_EMITTER=On -DFLB_FILTER_REWRITE_TAG=On -DFLB_OUT_NULL=On -DFLB_LUAJIT=Off -DFLB_WASM=Off -DFLB_WAMRC=Off -DFLB_SIGNV4=Off -DFLB_AWS=Off -DFLB_KAFKA=Off -DFLB_ZIG=Off -DFLB_SQLDB=Off -DFLB_PROXY_GO=Off -DFLB_EXAMPLES=Off

all:
	@set -eu; \
	test "$$(uname -s)" = Linux; \
	for tool in go limactl qemu-system-$(LIMA_ARCH) curl sha256sum tar; do command -v "$$tool" >/dev/null || { echo "missing host tool: $$tool" >&2; exit 1; }; done; \
	test -r /dev/kvm -a -w /dev/kvm || { echo "read/write access to /dev/kvm is required" >&2; exit 1; }; \
	qemu_version=$$(qemu-system-$(LIMA_ARCH) --version | awk 'NR == 1 { print $$4 }'); \
	test "$$(printf '%s\n' '$(QEMU_MIN_VERSION)' "$$qemu_version" | sort -V | head -n 1)" = '$(QEMU_MIN_VERSION)' || { echo "QEMU $(QEMU_MIN_VERSION) or newer is required on Linux; found $$qemu_version" >&2; exit 1; }; \
	limactl --version | grep -F '$(LIMA_VERSION)' >/dev/null || { echo "Lima $(LIMA_VERSION) is required" >&2; exit 1; }; \
	GOTOOLCHAIN=go$(GO_VERSION) go version | grep -F 'go$(GO_VERSION)' >/dev/null || { echo "Go $(GO_VERSION) could not be selected" >&2; exit 1; }; \
	rm -f result.json flamegraph.svg; \
	rm -rf '$(TMP_ROOT)'; \
	mkdir -p '$(TMP_ROOT)/bin' '$(TMP_ROOT)/instrumented-source'; \
	GOTOOLCHAIN=go$(GO_VERSION) go test -count=1 ./...; \
	GOTOOLCHAIN=go$(GO_VERSION) CGO_ENABLED=0 go build -o '$(TMP_ROOT)/bin/host-contention-poc' .; \
	GOBIN='$(TMP_ROOT)/bin' GOTOOLCHAIN=go$(GO_VERSION) go install go.opentelemetry.io/otelc/tool/cmd/otelc@v$(OTELC_VERSION); \
	cp main.go go.mod go.sum '$(TMP_ROOT)/instrumented-source/'; \
	(cd '$(TMP_ROOT)/instrumented-source' && CGO_ENABLED=0 '$(TMP_ROOT)/bin/otelc' go build -o '$(TMP_ROOT)/bin/checkout-api' .); \
	curl -fsSL 'https://raw.githubusercontent.com/brendangregg/FlameGraph/$(FLAMEGRAPH_COMMIT)/flamegraph.pl' -o '$(TMP_ROOT)/bin/flamegraph.pl'; \
	echo '$(FLAMEGRAPH_SHA256)  $(TMP_ROOT)/bin/flamegraph.pl' | sha256sum -c -; \
	chmod 0755 '$(TMP_ROOT)/bin/flamegraph.pl'; \
	curl -fsSI '$(IMAGE_URL)' >/dev/null; \
	{ \
	  printf '%s\n' \
	    'arch: $(LIMA_ARCH)' \
	    'vmType: qemu' \
	    'cpus: 4' \
	    'memory: 6GiB' \
	    'disk: 30GiB' \
	    'images:' \
	    '  - location: $(IMAGE_URL)' \
	    '    arch: $(LIMA_ARCH)' \
	    '    digest: sha256:$(IMAGE_SHA256)' \
	    'containerd:' \
	    '  system: false' \
	    '  user: false' \
	    'mounts: []' \
	    'upgradePackages: false' \
	    'provision:' \
	    '  - mode: system' \
	    '    script: |' \
	    '      set -eu' \
	    '      export DEBIAN_FRONTEND=noninteractive' \
	    '      apt-get update' \
	    '      apt-get install -y --no-install-recommends ca-certificates curl tar gcc g++ git cmake make flex bison libyaml-dev libssl-dev libsqlite3-dev pkg-config binutils' \
	    '      timedatectl set-ntp false' \
	    '      mkdir -p /usr/local/bin'; \
	} > '$(LIMA_CONFIG)'; \
	{ \
	  printf '%s\n' \
	    'extensions:' \
	    '  health_check:' \
	    '    endpoint: 127.0.0.1:13133' \
	    'receivers:' \
	    '  otlp:' \
	    '    protocols:' \
	    '      grpc:' \
	    '        endpoint: 127.0.0.1:4317' \
	    '      http:' \
	    '        endpoint: 127.0.0.1:4318' \
	    '  host_metrics:' \
	    '    collection_interval: 250ms' \
	    '    scrapers:' \
	    '      cpu:' \
	    '        metrics:' \
	    '          system.cpu.time:' \
	    '            enabled: true' \
	    '          system.cpu.utilization:' \
	    '            enabled: true' \
	    '      process:' \
	    '        include:' \
	    '          match_type: strict' \
	    '          names: [checkout-api, client, fluent-bit]' \
	    '        mute_process_exe_error: true' \
	    '        mute_process_name_error: true' \
	    '        metrics:' \
	    '          process.cpu.time:' \
	    '            enabled: true' \
	    '          process.context_switches:' \
	    '            enabled: true' \
	    'processors:' \
	    '  batch:' \
	    '    timeout: 200ms' \
	    'exporters:' \
	    '  file/traces:' \
	    '    path: /tmp/host-contention-lab/traces.json' \
	    '    format: json' \
	    '    append: true' \
	    '    flush_interval: 250ms' \
	    '  file/metrics:' \
	    '    path: /tmp/host-contention-lab/metrics.json' \
	    '    format: json' \
	    '    append: true' \
	    '    flush_interval: 250ms' \
	    'service:' \
	    '  telemetry:' \
	    '    metrics:' \
	    '      level: none' \
	    '      readers: []' \
	    '  extensions: [health_check]' \
	    '  pipelines:' \
	    '    traces:' \
	    '      receivers: [otlp]' \
	    '      processors: [batch]' \
	    '      exporters: [file/traces]' \
	    '    metrics:' \
	    '      receivers: [host_metrics]' \
	    '      processors: [batch]' \
	    '      exporters: [file/metrics]'; \
	} > '$(OTELCOL_CONFIG)'; \
	{ \
	  printf '%s\n' \
	    'receivers:' \
	    '  profiling:' \
	    '    samples_per_second: 49' \
	    '    reporter_interval: 1s' \
	    'exporters:' \
	    '  file/profiles:' \
	    '    path: /tmp/host-contention-lab/profiles.json' \
	    '    format: json' \
	    '    append: true' \
		'    flush_interval: 1s' \
	    'service:' \
	    '  telemetry:' \
	    '    metrics:' \
	    '      level: none' \
	    '      readers: []' \
	    '  pipelines:' \
	    '    profiles:' \
	    '      receivers: [profiling]' \
	    '      exporters: [file/profiles]'; \
	} > '$(PROFILER_CONFIG)'; \
	{ \
	  printf '%s\n' \
	    'service:' \
	    '  flush: 1' \
	    '  log_level: info' \
	    '  http_server: true' \
	    '  http_listen: 127.0.0.1' \
	    '  http_port: 2020' \
	    '  parsers_file: /tmp/host-contention-lab/parsers.conf' \
	    'pipeline:' \
	    '  inputs:' \
	    '    - name: tail' \
	    '      path: /tmp/host-contention-lab/fluent-logs/*.log' \
	    '      tag: app.logs' \
	    '      parser: json' \
	    '      threaded: false' \
	    '      read_from_head: true' \
	    '      refresh_interval: 1' \
	    '      processors:' \
	    '        logs:' \
	    '          - name: rewrite_tag' \
	    '            emitter_name: lab_emitter' \
	    '            rule: "$$log ^.+$$ routed false"' \
	    '  outputs:' \
	    '    - name: null' \
	    '      match: "*"'; \
	} > '$(FLB_BASELINE_CONFIG)'; \
	sed 's/threaded: false/threaded: true/' '$(FLB_BASELINE_CONFIG)' > '$(FLB_INCIDENT_CONFIG)'; \
	{ printf '%s\n' '[PARSER]' '    Name json' '    Format json'; } > '$(FLB_PARSER_CONFIG)'; \
	limactl delete --force --yes '$(INSTANCE)' >/dev/null 2>&1 || true; \
	limactl validate '$(LIMA_CONFIG)'; \
	limactl create --tty=false --name='$(INSTANCE)' '$(LIMA_CONFIG)'; \
	limactl start --tty=false --timeout=30m '$(INSTANCE)'; \
	limactl shell '$(INSTANCE)' -- sudo mkdir -p /tmp/host-contention-install /tmp/flb-src-$(FLB_VERSION_OLD) /tmp/flb-src-$(FLB_VERSION_FIXED); \
	printf 'Downloading pinned Fluent Bit source releases...\n'; \
	limactl shell '$(INSTANCE)' -- sudo curl -fsSL --retry 5 --retry-all-errors --retry-delay 3 --connect-timeout 15 --max-time 600 -o /tmp/host-contention-install/fluent-bit-$(FLB_VERSION_OLD).tar.gz '$(FLB_OLD_URL)'; \
	limactl shell '$(INSTANCE)' -- sudo bash -c 'echo "$(FLB_OLD_SHA256)  /tmp/host-contention-install/fluent-bit-$(FLB_VERSION_OLD).tar.gz" | sha256sum -c -'; \
	limactl shell '$(INSTANCE)' -- sudo curl -fsSL --retry 5 --retry-all-errors --retry-delay 3 --connect-timeout 15 --max-time 600 -o /tmp/host-contention-install/fluent-bit-$(FLB_VERSION_FIXED).tar.gz '$(FLB_FIXED_URL)'; \
	limactl shell '$(INSTANCE)' -- sudo bash -c 'echo "$(FLB_FIXED_SHA256)  /tmp/host-contention-install/fluent-bit-$(FLB_VERSION_FIXED).tar.gz" | sha256sum -c -'; \
	limactl shell '$(INSTANCE)' -- sudo tar -xzf /tmp/host-contention-install/fluent-bit-$(FLB_VERSION_OLD).tar.gz --strip-components=1 -C /tmp/flb-src-$(FLB_VERSION_OLD); \
	limactl shell '$(INSTANCE)' -- sudo tar -xzf /tmp/host-contention-install/fluent-bit-$(FLB_VERSION_FIXED).tar.gz --strip-components=1 -C /tmp/flb-src-$(FLB_VERSION_FIXED); \
	printf 'Building Fluent Bit $(FLB_VERSION_OLD) with symbols...\n'; \
	limactl shell '$(INSTANCE)' -- sudo cmake -S /tmp/flb-src-$(FLB_VERSION_OLD) -B /tmp/flb-build-$(FLB_VERSION_OLD) $(FLB_CMAKE_OPTIONS) > '$(TMP_ROOT)/flb-configure-$(FLB_VERSION_OLD).log' 2>&1 || { tail -n 60 '$(TMP_ROOT)/flb-configure-$(FLB_VERSION_OLD).log'; exit 1; }; \
	limactl shell '$(INSTANCE)' -- sudo cmake -S /tmp/flb-src-$(FLB_VERSION_OLD) -B /tmp/flb-build-$(FLB_VERSION_OLD) $(FLB_CMAKE_OPTIONS) -DCMAKE_C_FLAGS="-O2 -g -fno-omit-frame-pointer -fno-optimize-sibling-calls -I/tmp/flb-src-$(FLB_VERSION_OLD)/include -I/tmp/flb-src-$(FLB_VERSION_OLD)/lib/monkey/include -I/tmp/flb-src-$(FLB_VERSION_OLD)/lib/cfl/include -include fluent-bit/flb_upstream_ha.h -include fluent-bit/flb_config_map.h" > '$(TMP_ROOT)/flb-configure-$(FLB_VERSION_OLD)-symbols.log' 2>&1 || { tail -n 60 '$(TMP_ROOT)/flb-configure-$(FLB_VERSION_OLD)-symbols.log'; exit 1; }; \
	limactl shell '$(INSTANCE)' -- sudo cmake --build /tmp/flb-build-$(FLB_VERSION_OLD) --parallel 4 > '$(TMP_ROOT)/flb-build-$(FLB_VERSION_OLD).log' 2>&1 || { tail -n 60 '$(TMP_ROOT)/flb-build-$(FLB_VERSION_OLD).log'; exit 1; }; \
	limactl shell '$(INSTANCE)' -- sudo install -D -m 0755 /tmp/flb-build-$(FLB_VERSION_OLD)/bin/fluent-bit /opt/fluent-bit/$(FLB_VERSION_OLD)/bin/fluent-bit; \
	printf 'Building Fluent Bit $(FLB_VERSION_FIXED) with symbols...\n'; \
	limactl shell '$(INSTANCE)' -- sudo cmake -S /tmp/flb-src-$(FLB_VERSION_FIXED) -B /tmp/flb-build-$(FLB_VERSION_FIXED) $(FLB_CMAKE_OPTIONS) > '$(TMP_ROOT)/flb-configure-$(FLB_VERSION_FIXED).log' 2>&1 || { tail -n 60 '$(TMP_ROOT)/flb-configure-$(FLB_VERSION_FIXED).log'; exit 1; }; \
	limactl shell '$(INSTANCE)' -- sudo cmake -S /tmp/flb-src-$(FLB_VERSION_FIXED) -B /tmp/flb-build-$(FLB_VERSION_FIXED) $(FLB_CMAKE_OPTIONS) -DCMAKE_C_FLAGS="-O2 -g -fno-omit-frame-pointer -fno-optimize-sibling-calls -I/tmp/flb-src-$(FLB_VERSION_FIXED)/include -I/tmp/flb-src-$(FLB_VERSION_FIXED)/lib/monkey/include -I/tmp/flb-src-$(FLB_VERSION_FIXED)/lib/cfl/include -include fluent-bit/flb_upstream_ha.h -include fluent-bit/flb_config_map.h" > '$(TMP_ROOT)/flb-configure-$(FLB_VERSION_FIXED)-symbols.log' 2>&1 || { tail -n 60 '$(TMP_ROOT)/flb-configure-$(FLB_VERSION_FIXED)-symbols.log'; exit 1; }; \
	limactl shell '$(INSTANCE)' -- sudo cmake --build /tmp/flb-build-$(FLB_VERSION_FIXED) --parallel 4 > '$(TMP_ROOT)/flb-build-$(FLB_VERSION_FIXED).log' 2>&1 || { tail -n 60 '$(TMP_ROOT)/flb-build-$(FLB_VERSION_FIXED).log'; exit 1; }; \
	limactl shell '$(INSTANCE)' -- sudo install -D -m 0755 /tmp/flb-build-$(FLB_VERSION_FIXED)/bin/fluent-bit /opt/fluent-bit/$(FLB_VERSION_FIXED)/bin/fluent-bit; \
	printf 'Installing pinned OpenTelemetry binaries...\n'; \
	limactl shell '$(INSTANCE)' -- sudo curl -fsSL --retry 5 --retry-all-errors --retry-delay 3 --connect-timeout 15 --max-time 600 -o /tmp/host-contention-install/otelcol-contrib.tar.gz '$(OTELCOL_URL)'; \
	limactl shell '$(INSTANCE)' -- sudo bash -c 'echo "$(OTELCOL_SHA256)  /tmp/host-contention-install/otelcol-contrib.tar.gz" | sha256sum -c -'; \
	limactl shell '$(INSTANCE)' -- sudo tar -xzf /tmp/host-contention-install/otelcol-contrib.tar.gz -C /tmp/host-contention-install otelcol-contrib; \
	limactl shell '$(INSTANCE)' -- sudo install -m 0755 /tmp/host-contention-install/otelcol-contrib /usr/local/bin/otelcol-contrib; \
	limactl shell '$(INSTANCE)' -- sudo curl -fsSL --retry 5 --retry-all-errors --retry-delay 3 --connect-timeout 15 --max-time 600 -o /tmp/host-contention-install/otelcol-ebpf-profiler.tar.gz '$(PROFILER_URL)'; \
	limactl shell '$(INSTANCE)' -- sudo bash -c 'echo "$(PROFILER_SHA256)  /tmp/host-contention-install/otelcol-ebpf-profiler.tar.gz" | sha256sum -c -'; \
	limactl shell '$(INSTANCE)' -- sudo tar -xzf /tmp/host-contention-install/otelcol-ebpf-profiler.tar.gz -C /tmp/host-contention-install otelcol-ebpf-profiler; \
	limactl shell '$(INSTANCE)' -- sudo install -m 0755 /tmp/host-contention-install/otelcol-ebpf-profiler /usr/local/bin/otelcol-ebpf-profiler; \
	limactl shell '$(INSTANCE)' -- sudo rm -rf /tmp/host-contention-install /tmp/flb-src-$(FLB_VERSION_OLD) /tmp/flb-src-$(FLB_VERSION_FIXED) /tmp/flb-build-$(FLB_VERSION_OLD) /tmp/flb-build-$(FLB_VERSION_FIXED); \
	printf 'Copying application and telemetry configuration...\n'; \
	limactl shell '$(INSTANCE)' -- sudo mkdir -p /tmp/host-contention-lab/fluent-logs; \
	limactl shell '$(INSTANCE)' -- sudo chmod 0777 /tmp/host-contention-lab /tmp/host-contention-lab/fluent-logs; \
	limactl copy '$(TMP_ROOT)/bin/host-contention-poc' '$(INSTANCE):/tmp/host-contention-lab/client'; \
	limactl copy '$(TMP_ROOT)/bin/checkout-api' '$(INSTANCE):/tmp/host-contention-lab/checkout-api'; \
	limactl copy '$(OTELCOL_CONFIG)' '$(INSTANCE):/tmp/host-contention-lab/otelcol.yaml'; \
	limactl copy '$(PROFILER_CONFIG)' '$(INSTANCE):/tmp/host-contention-lab/profiler.yaml'; \
	limactl copy '$(FLB_BASELINE_CONFIG)' '$(INSTANCE):/tmp/host-contention-lab/fluent-bit-baseline.yaml'; \
	limactl copy '$(FLB_INCIDENT_CONFIG)' '$(INSTANCE):/tmp/host-contention-lab/fluent-bit-incident.yaml'; \
	limactl copy '$(FLB_PARSER_CONFIG)' '$(INSTANCE):/tmp/host-contention-lab/parsers.conf'; \
	limactl shell '$(INSTANCE)' -- sudo chmod 0755 /tmp/host-contention-lab/client /tmp/host-contention-lab/checkout-api; \
	limactl shell '$(INSTANCE)' -- sudo chmod 0644 /tmp/host-contention-lab/otelcol.yaml /tmp/host-contention-lab/profiler.yaml /tmp/host-contention-lab/fluent-bit-baseline.yaml /tmp/host-contention-lab/fluent-bit-incident.yaml /tmp/host-contention-lab/parsers.conf; \
	if [ "$(POC_LAB)" = 1 ]; then \
	  GOTOOLCHAIN=go$(GO_VERSION) go test -run '^TestLab$$' -lab -count=1 -timeout=30m -v .; \
	else \
	  GOTOOLCHAIN=go$(GO_VERSION) go test -run '^TestE2E$$' -e2e -count=1 -timeout=30m -v .; \
	fi

test:
	go test -count=1 ./...

clean:
	-limactl delete --force --yes '$(INSTANCE)'
	rm -rf '$(TMP_ROOT)'

lab:
	$(MAKE) POC_LAB=1 all
