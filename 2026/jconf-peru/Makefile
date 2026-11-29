.DEFAULT_GOAL := all

.PHONY: all test clean lab

SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
.ONESHELL:

JCCF_LAB ?= 0
TMPDIR ?= /tmp
STATE_DIR ?= $(TMPDIR)/jccf-experiment-$(shell id -u)
CACHE_DIR := $(CURDIR)/.cache
OTLP_PORT ?= 14318
K3S_API_134_PORT := 16434
K3S_API_135_PORT := 16435

LIMA_VERSION := 2.1.4
K3S_134_VERSION := v1.34.13+k3s1
K3S_135_VERSION := v1.35.10+k3s1
K3S_134_TAG := v1.34.13%2Bk3s1
K3S_135_TAG := v1.35.10%2Bk3s1
K3S_134_SHA256 := b9a7c47aab81db66d0253378ddea0d06f8a6dca4dace7a26db3f00fa2f0e3717
K3S_135_SHA256 := 5cd49f0faca5b2ea4355d4761e7b1445b8aa05cd50e612fd9c370551db49e5e2
LINUX_KERNEL_RELEASE := 7.0.0-42-generic
LINUX_KERNEL_PACKAGE_VERSION := 7.0.0-42.42~24.04.1
CLANG_VERSION := 18.1.3
LIMA_IMAGE_URL := https://cloud-images.ubuntu.com/releases/noble/release-20261017/ubuntu-24.04-server-cloudimg-amd64.img
LIMA_IMAGE := $(notdir $(LIMA_IMAGE_URL))
LIMA_IMAGE_SHA256 := 04e8f2461a16a44e78a370284471f29616cdd9baf1893df25807b71f985b6c94

OTELCOL_VERSION := 0.165.0
OTELCOL_IMAGE := docker.io/otel/opentelemetry-collector-contrib:$(OTELCOL_VERSION)
OTELCOL_DIGEST := sha256:e40d61f10c9a617cca1ffd1be4d7e2b3a4b0f0001798ff07e58cabe82e618cea
OTELCOL_CONFIG_DIGEST := sha256:1080afcdde7624998314ebd6cc707c401436f00dfbd778eb9d0466f7a2501c40
JAVA_COMPILER_IMAGE := docker.io/adoptopenjdk/openjdk9:jdk-9.0.4.11-alpine

define JAVA_IMAGE_PINS
8|docker.io/library/adoptopenjdk:8u292-b10-jdk-hotspot|sha256:cb26824ba0a8c645ed41295be1dd5039a08aef1bc7b7797fdb6719ca0f40ef8d|sha256:0a555fb3a3f69ac77e7134a1b7e706f1c079c2a30a83dd3dfe461d1ff4a8afa5
9|$(JAVA_COMPILER_IMAGE)|sha256:0290c55ce1d8c111c7a30681456ce64fc50b1f1f814ac3bb0c228ae71b4bf4df|sha256:d10fa1fb979b7ee63e257e32a395e953367ac5a49ae17d6d301c5e9b4b848bef
10|docker.io/adoptopenjdk/openjdk10:jdk-10.0.2.13|sha256:dde591d37a021d609f606b1139f2489802b03a62c5d1a8c2e0f845a579a6c92c|sha256:bdcc0eefe71567bf517cb71bc15de5bce4365226187bf8f6b8df4a8442960112
11|docker.io/amd64/adoptopenjdk:11.0.11_9-jdk-hotspot|sha256:2e491ec90eb6b438e172b486ce0ef221043e38472e35a5b8418db583800e1e8e|sha256:fd22b579185389e40922764c514a3a996f264479b85877b9392ca2f5039d94fd
12|docker.io/adoptopenjdk/openjdk12:jdk-12.0.2_10|sha256:7297b7e02f7c94713bc8664c819e8a4af3552459ec9d7aeae2466ea718f5ecf3|sha256:38066eacb3b278aa0438e86b4f835d64fc86cc29502805740bcdc9377309cae2
13|docker.io/adoptopenjdk/openjdk13:jdk-13.0.2_8-ubuntu|sha256:6dd6503a2a84cd72f0b8a4727cafc5873cd51aad5978502411e166518fcf4fd3|sha256:64b422eedf4b168ed5398ebac48f97d0d3039b057e80add0936b011d6241d781
14|docker.io/adoptopenjdk/openjdk14:jdk-14.0.2_12-ubuntu-slim|sha256:f565827dc05afeafc1dfbe4890fdb70d96c02cdeee968d07f9a6bdf1d5e5b006|sha256:0c9dd965abdf5139e5855bac341350b018de6a6d0243855804813df543b354aa
15|docker.io/library/adoptopenjdk:15.0.2_7-jdk-hotspot|sha256:e7d2827bad7f63bfc6c8000a90696746fafe1097d96875e23566486639b10820|sha256:3d1e4aec1ba706bcaf7f37bcf97c17d4a8d40ba4ced8ed7d4831859c2451f6fd
16|docker.io/library/adoptopenjdk:16.0.1_9-jdk-hotspot|sha256:f872bb02bbb761d09d3b96fbd2140ea24173651da14de39db23185e522531f8d|sha256:47078e718afa7b132c9ef90600ccc5f41fe0f2c297aa01717cc6bb057adb42c1
endef

all:
	@lima_dir="$${LIMA_HOME:-$$HOME/.lima}"
	mkdir -p -- "$$lima_dir"
	if flock -n -E 75 --close "$$lima_dir" bash -eu -o pipefail /dev/fd/8 8<<'JCCF_ALL'
	echo "JCCF: checking the supported host"
	test "$$(uname -s)" = Linux || { echo "Linux is required" >&2; exit 1; }
	test "$$(uname -m)" = x86_64 || { echo "this pinned experiment requires x86_64" >&2; exit 1; }
	for tool in go limactl qemu-system-x86_64 clang skopeo curl sha256sum tar jq ss awk grep sed sort head wc flock mktemp; do
	  command -v "$$tool" >/dev/null || { echo "missing host tool: $$tool" >&2; exit 1; }
	done
	test -r /dev/kvm -a -w /dev/kvm || { echo "read and write access to /dev/kvm is required" >&2; exit 1; }
	limactl --version | grep -F "limactl version $(LIMA_VERSION)" >/dev/null || {
	  echo "Lima $(LIMA_VERSION) is required" >&2
	  exit 1
	}
	qemu_version=$$(qemu-system-x86_64 --version | awk 'NR == 1 {print $$4}')
	test -n "$$qemu_version" || { echo "cannot read QEMU version" >&2; exit 1; }
	test "$$(printf '%s\n' 6.2.0 "$$qemu_version" | sort -V | head -n 1)" = 6.2.0 || {
	  echo "QEMU 6.2.0 or newer is required; found $$qemu_version" >&2
	  exit 1
	}
	go version
	clang --version | head -n 1
	skopeo --version
	listeners=$$(ss -H -ltn "sport = :$(OTLP_PORT)")
	test -z "$$listeners" || { echo "OTLP port $(OTLP_PORT) is already in use" >&2; exit 1; }
	test -f fingerprint.c || { echo "fingerprint.c is missing" >&2; exit 1; }
	test -f Wait.java || { echo "Wait.java is missing" >&2; exit 1; }
	instances=$$(limactl list --json)
	check_instance() {
	  local name="$$1" port="$$2" vm listeners pid dir cmdline
	  vm=$$(printf '%s\n' "$$instances" | jq -c --arg name "$$name" 'select(.name == $$name)')
	  if test -n "$$vm"; then
	    jq -e --arg marker "JCCF ownership marker jccf-experiment-v1 $$name" \
	      '.message == $$marker and .arch == "x86_64" and .vmType == "qemu" and
	       (.status == "Running" or .status == "Stopped")' <<< "$$vm" >/dev/null || {
	      echo "$$name has unexpected ownership, architecture, or Lima status" >&2
	      return 1
	    }
	    jq -e --arg state "$(STATE_DIR)" --arg cache "$(CACHE_DIR)" '
	      .config.mountType == "9p" and
	      ([.config.mounts[] | select(.mountPoint == "/mnt/jccf")] |
	        length == 1 and .[0].location == $$state and .[0].writable == true) and
	      ([.config.mounts[] | select(.mountPoint == "/mnt/jccf-cache")] |
	        length == 1 and .[0].location == $$cache and .[0].writable == false)
	    ' <<< "$$vm" >/dev/null || {
	      echo "$$name lacks the expected state and read-only cache mounts; run make clean for one-time recreation" >&2
	      return 1
	    }
	    jq -e --argjson port "$$port" '
	      any(.config.portForwards[]; .guestPort == 6443 and .hostPort == $$port and
	          .hostIP == "127.0.0.1" and .guestIP == "127.0.0.1" and .static)
	    ' <<< "$$vm" >/dev/null || { echo "$$name lacks the expected API port forward" >&2; return 1; }
	  fi
	  listeners=$$(ss -H -ltnp "sport = :$$port")
	  if test -n "$$listeners"; then
	    if test -n "$$vm" && jq -e '.status == "Running"' <<< "$$vm" >/dev/null &&
	       [[ "$$listeners" != *$$'\n'* ]] && [[ "$$listeners" =~ pid=([0-9]+) ]] &&
	       test "$$(awk '{print $$4}' <<< "$$listeners")" = "127.0.0.1:$$port"; then
	      pid="$${BASH_REMATCH[1]}"
	      dir=$$(jq -er '.dir' <<< "$$vm")
	      cmdline=$$(tr '\0' ' ' < "/proc/$$pid/cmdline")
	      [[ "$$cmdline" == "ssh: $$dir/ssh.sock [mux]"* ]] && return 0
	    fi
	    echo "API port $$port is occupied by a process other than the $$name Lima tunnel" >&2
	    return 1
	  fi
	}
	check_instance jccf-134 $(K3S_API_134_PORT)
	check_instance jccf-135 $(K3S_API_135_PORT)
	previous_run=
	if test -e "$(STATE_DIR)" || test -L "$(STATE_DIR)"; then
	  marker="$(STATE_DIR)/.jccf-owned"
	  if ! test -d "$(STATE_DIR)" -a ! -L "$(STATE_DIR)" -a -f "$$marker" -a ! -L "$$marker" ||
	     ! test "$$(stat -c %u "$(STATE_DIR)")" = "$$(id -u)" -a "$$(stat -c %u "$$marker")" = "$$(id -u)" ||
	     ! test "$$(cat "$$marker")" = "JCCF temporary workspace v1"; then
	    echo "refusing to reuse unowned temporary path $(STATE_DIR)" >&2
	    exit 1
	  fi
	  if test -f "$(STATE_DIR)/run-id"; then
	    previous_run=$$(cat "$(STATE_DIR)/run-id")
	    [[ "$$previous_run" =~ ^jccf-[0-9]{8}T[0-9]{6}-[0-9a-f]{16}$$ ]] || {
	      echo "invalid previous run ID in $(STATE_DIR)/run-id" >&2
	      exit 1
	    }
	  fi
	else
	  mkdir -m 0700 -- "$(STATE_DIR)"
	  printf '%s\n' 'JCCF temporary workspace v1' > "$(STATE_DIR)/.jccf-owned"
	  chmod 0600 "$(STATE_DIR)/.jccf-owned"
	fi

	if test -L "$(CACHE_DIR)" || { test -e "$(CACHE_DIR)" && test ! -d "$(CACHE_DIR)"; }; then
	  echo "invalid JCCF cache directory: $(CACHE_DIR)" >&2
	  exit 1
	fi
	mkdir -p -- "$(CACHE_DIR)"
	checksums="$(CACHE_DIR)/SHA256"
	if test -e "$$checksums" || test -L "$$checksums"; then
	  test -f "$$checksums" -a ! -L "$$checksums" || { echo "invalid checksum file: $$checksums" >&2; exit 1; }
	else
	  : > "$$checksums"
	fi
	record_checksum() (
	  local file="$$1" digest="$$2" temp
	  if grep -Fxq -- "$$file $$digest" "$$checksums"; then return; fi
	  temp=$$(mktemp "$$checksums.tmp.XXXXXX")
	  trap 'rm -f -- "$$temp"' EXIT
	  {
	    awk -v file="$$file" '$$1 != file' "$$checksums"
	    printf '%s %s\n' "$$file" "$$digest"
	  } | LC_ALL=C sort > "$$temp"
	  mv -T -- "$$temp" "$$checksums"
	)
	verify_checksum() {
	  test -f "$$2" -a ! -L "$$2" || { echo "invalid artifact: $$2" >&2; return 1; }
	  printf '%s  %s\n' "$$1" "$$2" | sha256sum -c -
	}
	cache_download() (
	  local url="$$1" output="$$2" expected="$$3" temp
	  if test -e "$$output" || test -L "$$output"; then
	    verify_checksum "$$expected" "$$output"
	    record_checksum "$${output##*/}" "$$expected"
	    return
	  fi
	  temp=$$(mktemp "$$output.tmp.XXXXXX")
	  trap 'rm -f -- "$$temp"' EXIT
	  curl -fL --retry 5 --retry-all-errors --retry-delay 3 "$$url" -o "$$temp"
	  verify_checksum "$$expected" "$$temp"
	  chmod 0644 "$$temp"
	  record_checksum "$${output##*/}" "$$expected"
	  mv -- "$$temp" "$$output"
	)
	echo "JCCF: verifying the pinned Lima image"
	cache_download "$(LIMA_IMAGE_URL)" "$(CACHE_DIR)/$(LIMA_IMAGE)" "$(LIMA_IMAGE_SHA256)"

	download_k3s() {
	  local release="$$1" tag="$$2" expected="$$3" binary base official
	  binary="$(CACHE_DIR)/k3s-$$release"
	  base="https://github.com/k3s-io/k3s/releases/download/$$tag"
	  if test ! -e "$$binary" -a ! -L "$$binary"; then
	    official=$$(curl -fL --retry 5 --retry-all-errors --retry-delay 3 "$$base/sha256sum-amd64.txt" |
	      awk '$$2 == "k3s" {print $$1}')
	    test "$$official" = "$$expected" || {
	      echo "official K3s $$tag checksum does not match the pin" >&2
	      return 1
	    }
	  fi
	  cache_download "$$base/k3s" "$$binary" "$$expected"
	}
	download_k3s 1.34 "$(K3S_134_TAG)" "$(K3S_134_SHA256)"
	download_k3s 1.35 "$(K3S_135_TAG)" "$(K3S_135_SHA256)"

	image_archive_name() {
	  local name="$$1"
	  name=$${name//\//+}
	  printf '%s.tar\n' "$${name//:/+}"
	}
	cache_image() (
	  local key="$$1" image="$$2" digest="$$3" image_id="$$4"
	  local file archive candidate expected repository archived_id
	  file=$$(image_archive_name "$$image")
	  archive="$(CACHE_DIR)/$$file"
	  candidate="$$archive"
	  if test -e "$$archive" || test -L "$$archive"; then
	    expected=$$(awk -v file="$$file" '$$1 == file && NF == 2 {print $$2}' "$$checksums")
	    if [[ ! "$$expected" =~ ^[a-f0-9]{64}$$ ]]; then
	      echo "missing or invalid SHA256 entry for $$file" >&2
	      return 1
	    fi
	    verify_checksum "$$expected" "$$archive"
	  else
	    repository=$${image%:*}
	    skopeo inspect --override-os linux --override-arch amd64 "docker://$$repository@$$digest" |
	      jq -e --arg digest "$$digest" '.Digest == $$digest and .Architecture == "amd64" and .Os == "linux"' >/dev/null || {
	      echo "$$image did not match $$digest for linux/amd64" >&2
	      return 1
	    }
	    candidate=$$(mktemp "$$archive.tmp.XXXXXX")
	    trap 'rm -f -- "$$candidate"' EXIT
	    skopeo copy --override-os linux --override-arch amd64 \
	      "docker://$$repository@$$digest" "docker-archive:$$candidate:$$image"
	  fi
	  archived_id=$$(skopeo inspect --raw "docker-archive:$$candidate:$$image" | jq -er '.config.digest')
	  test "$$archived_id" = "$$image_id" || { echo "$$image archive config digest mismatch" >&2; return 1; }
	  if test "$$candidate" != "$$archive"; then
	    expected=$$(sha256sum "$$candidate" | awk '{print $$1}')
	    record_checksum "$$file" "$$expected"
	    mv -T -- "$$candidate" "$$archive"
	  fi
	  printf '%s\t%s\t%s\n' "$$key" "$$digest" "$$image_id" >> "$(STATE_DIR)/image-identities.tsv"
	)

	echo "JCCF: verifying the Collector and all nine historical JVM images"
	: > "$(STATE_DIR)/image-identities.tsv"
	cache_image collector "$(OTELCOL_IMAGE)" "$(OTELCOL_DIGEST)" "$(OTELCOL_CONFIG_DIGEST)"
	while IFS='|' read -r major image digest image_id <&3; do
	  test -n "$$major" || continue
	  cache_image "$$major" "$$image" "$$digest" "$$image_id"
	done 3<<-'JCCF_JAVA_IMAGES'
	$(JAVA_IMAGE_PINS)
	JCCF_JAVA_IMAGES

	write_lima_config() {
	  local indent2='  ' indent4='    ' indent6='      ' indent8='        ' indent10='          ' indent12='            ' indent14='              '
	  name="$$1"
	  cat > "$(STATE_DIR)/lima-$$name.yaml" <<YAML
	minimumLimaVersion: "2.0.0"
	vmType: qemu
	os: Linux
	arch: x86_64
	images:
	$${indent2}- location: "$(CACHE_DIR)/$(LIMA_IMAGE)"
	$${indent4}arch: x86_64
	$${indent4}digest: sha256:$(LIMA_IMAGE_SHA256)
	cpus: 6
	memory: 10GiB
	disk: 70GiB
	mountType: 9p
	mounts:
	$${indent2}- location: "$(STATE_DIR)"
	$${indent4}mountPoint: /mnt/jccf
	$${indent4}writable: true
	$${indent2}- location: "$(CACHE_DIR)"
	$${indent4}mountPoint: /mnt/jccf-cache
	$${indent4}writable: false
	hostResolver:
	$${indent2}enabled: true
	timezone: America/Lima
	upgradePackages: false
	containerd:
	$${indent2}system: false
	$${indent2}user: false
	message: "JCCF ownership marker jccf-experiment-v1 {{.Name}}"
	YAML
	}
	install_guest_kernel() {
	  local name="$$1" cgroups="$$2" guest_ntp package installed
	  echo "JCCF: installing pinned kernel and BPF tools in $$name"
	  # Lima owns guest clock synchronization. Disable the guest NTP client so
	  # it cannot repeatedly correct toward an external server while Lima
	  # corrects toward the host clock.
	  limactl shell "$$name" -- sudo timedatectl set-ntp false
	  limactl shell "$$name" -- sudo systemctl disable --now systemd-timesyncd.service
	  guest_ntp=$$(limactl shell "$$name" -- timedatectl show --property=NTP --value)
	  test "$$guest_ntp" = no || {
	    echo "$$name guest NTP remains enabled after disabling systemd-timesyncd" >&2
	    exit 1
	  }
	  limactl shell "$$name" -- sh -c '! systemctl is-active --quiet systemd-timesyncd.service' || {
	    echo "$$name systemd-timesyncd remains active" >&2
	    exit 1
	  }
	  limactl shell "$$name" -- sudo bash -lc \
	    'set -eu; export DEBIAN_FRONTEND=noninteractive; apt-get update; apt-get install -y --no-install-recommends ca-certificates curl iptables iproute2 socat conntrack open-iscsi clang-18 llvm-18 libbpf-dev linux-tools-$(LINUX_KERNEL_RELEASE)=$(LINUX_KERNEL_PACKAGE_VERSION) linux-image-$(LINUX_KERNEL_RELEASE)=$(LINUX_KERNEL_PACKAGE_VERSION) linux-headers-$(LINUX_KERNEL_RELEASE)=$(LINUX_KERNEL_PACKAGE_VERSION)'
	  for package in linux-image-$(LINUX_KERNEL_RELEASE) linux-headers-$(LINUX_KERNEL_RELEASE) linux-tools-$(LINUX_KERNEL_RELEASE); do
	    installed=$$(limactl shell "$$name" -- dpkg-query -W -f='$${Version}\n' "$$package")
	    test "$$installed" = "$(LINUX_KERNEL_PACKAGE_VERSION)" || {
	      echo "$$name installed $$package version $$installed, expected $(LINUX_KERNEL_PACKAGE_VERSION)" >&2
	      exit 1
	    }
	  done
	  if test "$$cgroups" = v1; then
	    limactl shell "$$name" -- sudo bash -lc \
	      'set -eu; install -d -m 0755 /etc/default/grub.d; printf "%s\n" "GRUB_CMDLINE_LINUX_DEFAULT=\"systemd.unified_cgroup_hierarchy=0 systemd.legacy_systemd_cgroup_controller cgroup_enable=memory cgroup_memory=1 console=tty1 console=ttyS0\"" > /etc/default/grub.d/99-jccf-cgroups.cfg; update-grub'
	  fi
	  limactl stop "$$name"
	  limactl start --timeout=15m "$$name"
	}
	verify_guest() {
	  local name="$$1" cgroups="$$2" kernel cgroup_fs clang_version
	  limactl shell "$$name" -- bash -ec '
	    test "$$(uname -m)" = x86_64
	    test "$$(findmnt -n -M /mnt/jccf -o FSTYPE)" = 9p
	    test -w /mnt/jccf -a -r /mnt/jccf/.jccf-owned
	    test "$$(findmnt -n -M /mnt/jccf-cache -o FSTYPE)" = 9p
	    findmnt -n -M /mnt/jccf-cache -o VFS-OPTIONS | grep -Eq "(^|,)ro(,|$$)"
	    test -r /mnt/jccf-cache/$(LIMA_IMAGE)
	  ' || { echo "$$name failed guest architecture or mount verification" >&2; return 1; }
	  kernel=$$(limactl shell "$$name" -- uname -r)
	  test "$$kernel" = "$(LINUX_KERNEL_RELEASE)" || {
	    echo "$$name booted kernel $$kernel, expected $(LINUX_KERNEL_RELEASE)" >&2
	    exit 1
	  }
	  cgroup_fs=$$(limactl shell "$$name" -- stat -fc %T /sys/fs/cgroup)
	  if test "$$cgroups" = v1; then
	    test "$$cgroup_fs" != cgroup2fs || {
	      echo "$$name booted cgroups v2; expected cgroups v1" >&2
	      exit 1
	    }
	    limactl shell "$$name" -- sudo test -r /sys/fs/cgroup/memory/memory.limit_in_bytes
	  else
	    test "$$cgroup_fs" = cgroup2fs || {
	      echo "$$name booted cgroups v1; expected cgroups v2" >&2
	      exit 1
	    }
	    limactl shell "$$name" -- grep -qw memory /sys/fs/cgroup/cgroup.controllers
	  fi
	  limactl shell "$$name" -- sudo test -s /sys/kernel/btf/vmlinux
	  limactl shell "$$name" -- sudo bpftool feature probe kernel >/dev/null
	  clang_version=$$(limactl shell "$$name" -- clang-18 --version | awk 'NR == 1 {print $$4}')
	  test "$$clang_version" = "$(CLANG_VERSION)" || {
	    echo "$$name installed clang $$clang_version, expected $(CLANG_VERSION)" >&2
	    return 1
	  }
	}

	install_k3s() {
	  local name="$$1" release="$$2" kubelet_arg="$$3" kubelet_flag="" service
	  if test -n "$$kubelet_arg"; then
	    kubelet_flag="--kubelet-arg=$$kubelet_arg"
	  fi
	  service="$(STATE_DIR)/k3s-$$name.service"
	  limactl shell "$$name" -- sudo install -m 0755 "/mnt/jccf-cache/k3s-$$release" /usr/local/bin/k3s
	  cat > "$$service" <<-UNIT
	[Unit]
	Description=Lightweight Kubernetes
	Wants=network-online.target
	After=network-online.target
	[Service]
	Type=notify
	ExecStart=/usr/local/bin/k3s server --write-kubeconfig-mode=0644 --tls-san=127.0.0.1 --disable=traefik --node-name=$$name $${kubelet_flag}
	Restart=always
	RestartSec=5
	LimitNOFILE=1048576
	[Install]
	WantedBy=multi-user.target
	UNIT
	  limactl shell "$$name" -- sudo install -m 0644 "/mnt/jccf/k3s-$$name.service" /etc/systemd/system/k3s.service
	  limactl shell "$$name" -- sudo systemctl daemon-reload
	  limactl shell "$$name" -- sudo systemctl enable --now k3s
	  limactl shell "$$name" -- sudo k3s kubectl wait --for=create "node/$$name" --timeout=10m
	}
	verify_k3s() {
	  local name="$$1" version="$$2" api_port="$$3" kubelet_arg="$$4" expected="$$5" actual
	  limactl shell "$$name" -- sudo systemctl is-active --quiet k3s || {
	    echo "$$name K3s service is not active" >&2
	    return 1
	  }
	  limactl shell "$$name" -- sudo k3s kubectl wait --for=condition=Ready "node/$$name" --timeout=10m
	  actual=$$(limactl shell "$$name" -- sudo k3s --version | awk 'NR == 1 {print $$3}')
	  test "$$actual" = "$$version" || {
	    echo "$$name runs K3s $$actual, expected $$version" >&2
	    exit 1
	  }
	  actual=$$(limactl shell "$$name" -- sudo sha256sum /usr/local/bin/k3s | awk '{print $$1}')
	  test "$$actual" = "$$expected" || { echo "$$name installed K3s binary checksum mismatch" >&2; return 1; }
	  limactl shell "$$name" -- sudo k3s kubectl get nodes -o json |
	    jq -e --arg name "$$name" --arg version "$$version" --arg kernel "$(LINUX_KERNEL_RELEASE)" '
	      .items | length == 1 and .[0].metadata.name == $$name and
	      .[0].status.nodeInfo.architecture == "amd64" and .[0].status.nodeInfo.kubeletVersion == $$version and
	      .[0].status.nodeInfo.kernelVersion == $$kernel
	    ' >/dev/null || { echo "$$name node architecture, kernel, or Kubelet version mismatch" >&2; return 1; }
	  limactl shell "$$name" -- sudo k3s kubectl version -o json |
	    jq -e --arg version "$$version" '.serverVersion.gitVersion == $$version' >/dev/null ||
	    { echo "$$name Kubernetes API version mismatch" >&2; return 1; }
	  if test -n "$$kubelet_arg"; then
	    limactl shell "$$name" -- sudo journalctl -u k3s -b --no-pager |
	      grep -F -- "Running kubelet" | grep -F -- "--$$kubelet_arg" >/dev/null || {
	        echo "$$name kubelet did not start with --$$kubelet_arg" >&2
	        exit 1
	      }
	  fi
	  limactl shell "$$name" -- sudo cat /etc/rancher/k3s/k3s.yaml > "$(STATE_DIR)/kubeconfig-$$name"
	  sed -i "s#https://127.0.0.1:6443#https://127.0.0.1:$$api_port#g" \
	    "$(STATE_DIR)/kubeconfig-$$name"
	  chmod 0600 "$(STATE_DIR)/kubeconfig-$$name"
	}
	prepare_guest() {
	  local name="$$1" release="$$2" version="$$3" cgroups="$$4" port="$$5" kubelet_arg="$$6" expected="$$7" status
	  status=$$(printf '%s\n' "$$instances" | jq -r --arg name "$$name" 'select(.name == $$name) | .status')
	  if test -z "$$status"; then
	    echo "JCCF: creating $$name"
	    write_lima_config "$$name"
	    limactl create --yes --name="$$name" --port-forward="$$port:6443,static=true" "$(STATE_DIR)/lima-$$name.yaml"
	    limactl start --timeout=30m "$$name"
	    install_guest_kernel "$$name" "$$cgroups"
	    verify_guest "$$name" "$$cgroups"
	    install_k3s "$$name" "$$release" "$$kubelet_arg"
	  else
	    if test "$$status" = Stopped; then limactl start --timeout=15m "$$name"; fi
	    verify_guest "$$name" "$$cgroups"
	    echo "JCCF: checking the existing $$name"
	  fi
	  verify_k3s "$$name" "$$version" "$$port" "$$kubelet_arg" "$$expected"
	}
	prepare_guest jccf-134 1.34 "$(K3S_134_VERSION)" v1 $(K3S_API_134_PORT) "" "$(K3S_134_SHA256)"
	prepare_guest jccf-135 1.35 "$(K3S_135_VERSION)" v2 $(K3S_API_135_PORT) "housekeeping-interval=10ms" "$(K3S_135_SHA256)"

	import_image() {
	  local name="$$1" image="$$2" expected="$$3" archive actual
	  archive=$$(image_archive_name "$$image")
	  if actual=$$(limactl shell "$$name" -- sudo k3s crictl inspecti "$$image" 2>/dev/null | jq -er '.status.id') &&
	     test "$$actual" = "$$expected"; then
	    echo "JCCF: $$name already has $$image"
	    return
	  fi
	  limactl shell "$$name" -- sudo k3s ctr images import "/mnt/jccf-cache/$$archive"
	  actual=$$(limactl shell "$$name" -- sudo k3s crictl inspecti "$$image" | jq -er '.status.id')
	  test "$$actual" = "$$expected" || {
	    echo "$$name imported $$image with config digest $$actual, expected $$expected" >&2
	    return 1
	  }
	}
	import_images() {
	  local name="$$1" major image digest image_id count=0
	  while IFS='|' read -r major image digest image_id <&3; do
	    test -n "$$major" || continue
	    import_image "$$name" "$$image" "$$image_id"
	    count=$$((count + 1))
	  done 3<<-'JCCF_JAVA_IMAGES'
	$(JAVA_IMAGE_PINS)
	JCCF_JAVA_IMAGES
	  test "$$count" -eq 9 || { echo "verified $$count Java images in $$name, expected 9" >&2; return 1; }
	  import_image "$$name" "$(OTELCOL_IMAGE)" "$(OTELCOL_CONFIG_DIGEST)"
	}

	if test -n "$$previous_run"; then
	  for name in jccf-134 jccf-135; do
	    namespace=$$(limactl shell "$$name" -- sudo k3s kubectl get namespace jccf --ignore-not-found -o name)
	    if test "$$namespace" = namespace/jccf; then
	      limactl shell "$$name" -- sudo k3s kubectl delete pods,configmaps -n jccf \
	        -l "jccf.dev/experiment=$$previous_run" --ignore-not-found --timeout=90s
	    fi
	  done
	  # A previous lab may have left its loader running on the prediction guest.
	  limactl shell jccf-134 -- sudo bash -ec '
	    path=/mnt/jccf/jccf-134-jccf.pid
	    test -s "$$path" || exit 0
	    pid=$$(cat "$$path")
	    if [[ "$$pid" =~ ^[0-9]+$$ ]] && test "$$pid" -gt 1 &&
	       test "$$(readlink "/proc/$$pid/exe")" = /mnt/jccf/jccf &&
	       tr "\0" " " < "/proc/$$pid/cmdline" | grep -Fq -- "-cluster jccf-134"; then
	      kill -TERM "$$pid"
	      for attempt in {1..20}; do
	        test "$$(readlink "/proc/$$pid/exe")" = /mnt/jccf/jccf || break
	        sleep 0.25
	      done
	      test "$$(readlink "/proc/$$pid/exe")" != /mnt/jccf/jccf
	    fi
	    rm -f -- "$$path"
	  '
	fi
	import_images jccf-134
	import_images jccf-135

	rm -f -- "$(STATE_DIR)"/calibration-{16,25,50,100,250,500,1000}ms.tsv
	run_id="jccf-$$(date -u +%Y%m%dT%H%M%S)-$$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')"
	source_digest=$$(cat Makefile fingerprint.c main.go main_test.go Wait.java go.mod go.sum | sha256sum | awk '{print $$1}')
	printf '%s\n' "$$run_id" > "$(STATE_DIR)/run-id"
	printf '%s\n' "$$source_digest" > "$(STATE_DIR)/source-digest"

	echo "JCCF: compiling the Go loader and staging the Java workload source"
	CGO_ENABLED=0 go build -o "$(STATE_DIR)/jccf" .
	chmod 0755 "$(STATE_DIR)/jccf"
	install -m 0644 Wait.java "$(STATE_DIR)/Wait.java"
	install -m 0644 fingerprint.c "$(STATE_DIR)/fingerprint.c"

	echo "JCCF: verifying pinned javac and compiling the Java 8-compatible workload"
	limactl shell jccf-134 -- sudo k3s ctr run --rm \
	  --mount type=bind,src=/mnt/jccf,dst=/work,options=rbind:rw \
	  "$(JAVA_COMPILER_IMAGE)" jccf-javac-version \
	  /opt/java/openjdk/bin/javac -version
	limactl shell jccf-134 -- sudo k3s ctr run --rm \
	  --mount type=bind,src=/mnt/jccf,dst=/work,options=rbind:rw \
	  "$(JAVA_COMPILER_IMAGE)" jccf-java-compile \
	  /opt/java/openjdk/bin/javac --release 8 -d /work /work/Wait.java
	test -s "$(STATE_DIR)/Wait.class"

	write_collector_config() {
	  local indent2='  ' indent4='    ' indent6='      ' indent8='        ' indent10='          '
	  cluster="$$1"
	  interval="$$2"
	  config_path="$(STATE_DIR)/collector-$$cluster.yaml"
	  if [ "$$interval" != 1s ]; then config_path="$(STATE_DIR)/collector-$$cluster-$$interval.yaml"; fi
	  cat > "$$config_path" <<YAML
	receivers:
	$${indent2}otlp:
	$${indent4}protocols:
	$${indent6}http:
	$${indent8}endpoint: 0.0.0.0:4318
	$${indent2}kubeletstats:
	$${indent4}collection_interval: $$interval
	$${indent4}initial_delay: 0s
	$${indent4}auth_type: serviceAccount
	$${indent4}endpoint: https://\$${env:K8S_NODE_NAME}:10250
	$${indent4}insecure_skip_verify: true
	$${indent4}metric_groups: [container]
	$${indent4}metrics:
	$${indent6}container.memory.usage:
	$${indent8}enabled: true
	$${indent6}container.memory.working_set:
	$${indent8}enabled: true
	$${indent2}k8sobjects:
	$${indent4}auth_type: serviceAccount
	$${indent4}include_initial_state: true
	$${indent4}objects:
	$${indent6}- name: pods
	$${indent8}mode: watch
	$${indent8}namespaces: [jccf]
	$${indent8}label_selector: app=jccf
	$${indent6}- name: events
	$${indent8}mode: watch
	$${indent8}namespaces: [jccf]
	$${indent8}group: events.k8s.io
	processors:
	$${indent2}memory_limiter:
	$${indent4}check_interval: 1s
	$${indent4}limit_mib: 512
	$${indent4}spike_limit_mib: 128
	$${indent2}k8s_attributes:
	$${indent4}auth_type: serviceAccount
	$${indent4}filter:
	$${indent6}namespace: jccf
	$${indent4}extract:
	$${indent6}metadata:
	$${indent8}- k8s.namespace.name
	$${indent8}- k8s.pod.name
	$${indent8}- k8s.pod.uid
	$${indent8}- k8s.container.name
	$${indent8}- container.id
	$${indent2}batch:
	$${indent4}timeout: 1s
	$${indent4}send_batch_size: 256
	$${indent2}resource/prediction:
	$${indent4}attributes:
	$${indent6}- key: cluster
	$${indent8}value: $$cluster
	$${indent8}action: upsert
	$${indent6}- key: jccf.run.id
	$${indent8}value: $$run_id
	$${indent8}action: upsert
	$${indent2}resource/observation:
	$${indent4}attributes:
	$${indent6}- key: cluster
	$${indent8}value: $$cluster
	$${indent8}action: upsert
	$${indent6}- key: jccf.run.id
	$${indent8}value: $$run_id
	$${indent8}action: upsert
	exporters:
	$${indent2}otlp_http/host:
	$${indent4}endpoint: http://host.lima.internal:$(OTLP_PORT)
	$${indent4}encoding: proto
	$${indent4}compression: none
	$${indent4}timeout: 10s
	$${indent4}sending_queue:
	$${indent6}enabled: true
	$${indent6}num_consumers: 2
	$${indent6}queue_size: 256
	$${indent4}retry_on_failure:
	$${indent6}enabled: true
	$${indent6}max_elapsed_time: 30s
	service:
	$${indent2}pipelines:
	$${indent4}logs/prediction:
	$${indent6}receivers: [otlp]
	$${indent6}processors: [memory_limiter, resource/prediction, batch]
	$${indent6}exporters: [otlp_http/host]
	$${indent4}logs/observation:
	$${indent6}receivers: [k8sobjects]
	$${indent6}processors: [memory_limiter, k8s_attributes, resource/observation, batch]
	$${indent6}exporters: [otlp_http/host]
	$${indent4}metrics:
	$${indent6}receivers: [kubeletstats]
	$${indent6}processors: [memory_limiter, k8s_attributes, resource/observation, batch]
	$${indent6}exporters: [otlp_http/host]
	YAML
	}

	write_collector_resources() {
	  local indent2='  ' indent4='    ' indent6='      ' indent8='        ' indent10='          ' indent12='            ' indent14='              ' doc_separator='---'
	  cluster="$$1"
	  cat > "$(STATE_DIR)/collector-resources-$$cluster.yaml" <<YAML
	apiVersion: v1
	kind: ServiceAccount
	metadata:
	$${indent2}name: otel-collector
	$${indent2}namespace: jccf
	$${doc_separator}
	apiVersion: rbac.authorization.k8s.io/v1
	kind: Role
	metadata:
	$${indent2}name: otel-collector
	$${indent2}namespace: jccf
	rules:
	$${indent2}- apiGroups: [""]
	$${indent4}resources: ["pods"]
	$${indent4}verbs: ["get", "list", "watch"]
	$${indent2}- apiGroups: ["events.k8s.io"]
	$${indent4}resources: ["events"]
	$${indent4}verbs: ["get", "list", "watch"]
	$${doc_separator}
	apiVersion: rbac.authorization.k8s.io/v1
	kind: RoleBinding
	metadata:
	$${indent2}name: otel-collector
	$${indent2}namespace: jccf
	roleRef:
	$${indent2}apiGroup: rbac.authorization.k8s.io
	$${indent2}kind: Role
	$${indent2}name: otel-collector
	subjects:
	$${indent2}- kind: ServiceAccount
	$${indent4}name: otel-collector
	$${indent4}namespace: jccf
	$${doc_separator}
	apiVersion: rbac.authorization.k8s.io/v1
	kind: ClusterRole
	metadata:
	$${indent2}name: otel-kubelet-reader
	rules:
	$${indent2}- apiGroups: [""]
	$${indent4}resources: ["nodes", "nodes/stats", "nodes/proxy", "pods", "namespaces"]
	$${indent4}verbs: ["get", "list", "watch"]
	$${doc_separator}
	apiVersion: rbac.authorization.k8s.io/v1
	kind: ClusterRoleBinding
	metadata:
	$${indent2}name: otel-kubelet-reader
	roleRef:
	$${indent2}apiGroup: rbac.authorization.k8s.io
	$${indent2}kind: ClusterRole
	$${indent2}name: otel-kubelet-reader
	subjects:
	$${indent2}- kind: ServiceAccount
	$${indent4}name: otel-collector
	$${indent4}namespace: jccf
	$${doc_separator}
	apiVersion: v1
	kind: Pod
	metadata:
	$${indent2}name: otel-collector
	$${indent2}namespace: jccf
	$${indent2}labels:
	$${indent4}app: otel-collector
	spec:
	$${indent2}nodeName: $$cluster
	$${indent2}hostNetwork: true
	$${indent2}dnsPolicy: ClusterFirstWithHostNet
	$${indent2}serviceAccountName: otel-collector
	$${indent2}containers:
	$${indent4}- name: collector
	$${indent6}image: $(OTELCOL_IMAGE)
	$${indent6}imagePullPolicy: Never
	$${indent6}args: ["--config=/conf/collector.yaml"]
	$${indent6}env:
	$${indent8}- name: K8S_NODE_NAME
	$${indent10}valueFrom:
	$${indent12}fieldRef:
	$${indent14}fieldPath: spec.nodeName
	$${indent6}ports:
	$${indent8}- name: otlp-http
	$${indent10}containerPort: 4318
	$${indent10}protocol: TCP
	$${indent6}resources:
	$${indent8}requests:
	$${indent10}cpu: 100m
	$${indent10}memory: 128Mi
	$${indent8}limits:
	$${indent10}cpu: "1"
	$${indent10}memory: 512Mi
	$${indent6}readinessProbe:
	$${indent8}tcpSocket:
	$${indent10}port: otlp-http
	$${indent8}initialDelaySeconds: 5
	$${indent8}periodSeconds: 2
	$${indent8}timeoutSeconds: 1
	$${indent6}volumeMounts:
	$${indent8}- name: config
	$${indent10}mountPath: /conf
	$${indent10}readOnly: true
	$${indent2}volumes:
	$${indent4}- name: config
	$${indent6}configMap:
	$${indent8}name: otel-collector
	$${indent2}restartPolicy: Always
	YAML
	}
	install_collector() {
	  name="$$1"
	  interval="$$2"
	  write_collector_config "$$name" "$$interval"
	  config_file="collector-$$name.yaml"
	  if [ "$$interval" != 1s ]; then config_file="collector-$$name-$$interval.yaml"; fi
	  write_collector_resources "$$name"
	  limactl shell "$$name" -- sudo k3s kubectl create namespace jccf --dry-run=client -o yaml |
	    limactl shell "$$name" -- sudo k3s kubectl apply -f -
	  limactl shell "$$name" -- sudo k3s kubectl delete pod otel-collector -n jccf \
	    --ignore-not-found --timeout=2m
	  limactl shell "$$name" -- sudo k3s kubectl create configmap otel-collector -n jccf \
	    --from-file=collector.yaml="/mnt/jccf/$$config_file" \
	    --dry-run=client -o yaml |
	    limactl shell "$$name" -- sudo k3s kubectl apply -f -
	  limactl shell "$$name" -- sudo k3s kubectl apply -f "/mnt/jccf/collector-resources-$$name.yaml"
	  limactl shell "$$name" -- sudo k3s kubectl wait --for=condition=Ready \
	    pod/otel-collector -n jccf --timeout=5m
	}
	install_collector jccf-134 1s
	install_collector jccf-135 16ms
	for interval in 25ms 50ms 100ms 250ms 500ms 1s; do
	  write_collector_config jccf-135 "$$interval"
	done
	collector_config_digest=$$(cat "$(STATE_DIR)/collector-jccf-134.yaml" "$(STATE_DIR)/collector-jccf-135-16ms.yaml" "$(STATE_DIR)/collector-jccf-135-25ms.yaml" "$(STATE_DIR)/collector-jccf-135-50ms.yaml" "$(STATE_DIR)/collector-jccf-135-100ms.yaml" "$(STATE_DIR)/collector-jccf-135-250ms.yaml" "$(STATE_DIR)/collector-jccf-135-500ms.yaml" "$(STATE_DIR)/collector-jccf-135.yaml" | sha256sum | awk '{print $$1}')
	printf '%s\n' "$$collector_config_digest" > "$(STATE_DIR)/collector-config-digest"

	echo "JCCF: compiling and verifier-loading fingerprint.c for the 1.34 guest kernel"
	test -s fingerprint.c
	limactl shell jccf-134 -- sudo bpftool btf dump file /sys/kernel/btf/vmlinux format c \
	  > "$(STATE_DIR)/vmlinux.h"
	limactl shell jccf-134 -- clang-18 -O2 -g -target bpf -D__TARGET_ARCH_x86 \
	  -I/mnt/jccf -I/usr/include -I/usr/include/bpf \
	  -c /mnt/jccf/fingerprint.c -o /mnt/jccf/fingerprint.o
	test -s "$(STATE_DIR)/fingerprint.o"
	limactl shell jccf-134 -- sudo bash -lc \
	  'set -eu; pin_dir=$$(mktemp -d /sys/fs/bpf/jccf-validationXXXXXX); trap '\''rm -rf "$$pin_dir"'\'' EXIT; bpftool prog loadall /mnt/jccf/fingerprint.o "$$pin_dir"; test -n "$$(find "$$pin_dir" -type f -print -quit)"'

	echo "JCCF: handing the prepared environments to the Go E2E"
	rm -f -- results.json frequency-trails.svg
	if [ "$(JCCF_LAB)" = 1 ]; then
	  go test -run '^TestLab$$' -count=1 -timeout=45m -v . \
	    -args -lab -state-dir="$(STATE_DIR)" -otlp-port=$(OTLP_PORT)
	else
	  go test -run '^TestE2E$$' -count=1 -timeout=45m -v . \
	    -args -e2e -state-dir="$(STATE_DIR)" -otlp-port=$(OTLP_PORT)
	fi
	JCCF_ALL
	then
	  exit 0
	else
	  status=$$?
	  if test "$$status" = 75; then echo "another JCCF Make invocation is using this Lima directory" >&2; fi
	  exit "$$status"
	fi

test:
	@go test -count=1 ./...
	go vet ./...

clean:
	@lima_dir="$${LIMA_HOME:-$$HOME/.lima}"
	mkdir -p -- "$$lima_dir"
	if flock -n -E 75 --close "$$lima_dir" bash -eu -o pipefail /dev/fd/8 8<<'JCCF_CLEAN'
	for tool in limactl jq flock; do
	  command -v "$$tool" >/dev/null || { echo "missing host tool for safe cleanup: $$tool" >&2; exit 1; }
	done
	if test -e "$(STATE_DIR)" -o -L "$(STATE_DIR)"; then
	  expected=$$(realpath -m "$(TMPDIR)/jccf-experiment-$$(id -u)")
	  actual=$$(realpath -m "$(STATE_DIR)")
	  test "$$actual" = "$$expected" -a ! -L "$(STATE_DIR)" || {
	    echo "refusing to remove temporary path outside the JCCF workspace: $(STATE_DIR)" >&2
	    exit 1
	  }
	  test ! -L "$(STATE_DIR)/.jccf-owned" || { echo "refusing a symlinked state marker" >&2; exit 1; }
	  marker=$$(cat "$(STATE_DIR)/.jccf-owned" 2>/dev/null || true)
	  test "$$marker" = "JCCF temporary workspace v1" || {
	    echo "refusing to remove unmarked temporary path $(STATE_DIR)" >&2
	    exit 1
	  }
	  test "$$(stat -c %u "$(STATE_DIR)")" = "$$(id -u)" -a \
	       "$$(stat -c %u "$(STATE_DIR)/.jccf-owned")" = "$$(id -u)" || {
	    echo "refusing to remove JCCF workspace not owned by this user" >&2
	    exit 1
	  }
	fi
	instances=$$(limactl list --json)
	for name in jccf-134 jccf-135; do
	  if printf '%s\n' "$$instances" | jq -e --arg name "$$name" 'select(.name == $$name)' >/dev/null; then
	    message=$$(printf '%s\n' "$$instances" | jq -r --arg name "$$name" 'select(.name == $$name) | .message // ""')
	    marker="JCCF ownership marker jccf-experiment-v1 $$name"
	    case "$$message" in
	      "$$marker") ;;
	      *)
	        echo "refusing to delete $$name: Lima ownership marker is missing" >&2
	        exit 1
	        ;;
	    esac
	  fi
	done
	for name in jccf-134 jccf-135; do
	  if printf '%s\n' "$$instances" | jq -e --arg name "$$name" 'select(.name == $$name)' >/dev/null; then
	    echo "deleting JCCF-owned Lima VM $$name"
	    status=$$(printf '%s\n' "$$instances" | jq -r --arg name "$$name" 'select(.name == $$name) | .status')
	    if test "$$status" = Running; then limactl stop "$$name"; fi
	    limactl delete --yes "$$name"
	  fi
	done
	if test -e "$(STATE_DIR)" -o -L "$(STATE_DIR)"; then
	  rm -rf -- "$(STATE_DIR)"
	fi
	JCCF_CLEAN
	then
	  exit 0
	else
	  status=$$?
	  if test "$$status" = 75; then echo "another JCCF Make invocation is using this Lima directory" >&2; fi
	  exit "$$status"
	fi

lab: JCCF_LAB := 1
lab: all

