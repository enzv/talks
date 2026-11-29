#include "vmlinux.h"
#include <bpf/bpf_core_read.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_tracing.h>

#define EVENT_FINDING 0
#define EVENT_ERROR 1

#define SUPPORT_UNKNOWN 0
#define SUPPORT_SUPPORTED 1
#define SUPPORT_UNSUPPORTED 2

#define RISK_INSUFFICIENT 0
#define RISK_MEMORY_LIMIT 1
#define RISK_NO_KNOWN_RISK 2

#define ERROR_NOT_ELF 1
#define ERROR_UNKNOWN_RELEASE 2
#define MAX_PROGRAM_HEADERS 64
#define PAGE_SHIFT 12

#define PROCESS_PENDING 0
#define PROCESS_HEADER_VALID 1
#define PROCESS_DONE 2

struct finding_event {
	__u64 kernel_time_ns;
	__u64 start_time_ns;
	__u64 cgroup_id;
	__u32 pid;
	__u32 tgid;
	__u32 major;
	__u32 minor;
	__u32 update;
	__u32 build;
	__u8 event_type;
	__u8 hotspot;
	__u8 support;
	__u8 risk;
	__u32 error_code;
	char vendor[32];
	char version[64];
	char evidence[128];
};

struct process_key {
	__u64 start_time_ns;
	__u64 cgroup_id;
	__u32 tgid;
	__u32 reserved;
};

struct elf64_header {
	__u8 ident[16];
	__u16 type;
	__u16 machine;
	__u32 version;
	__u64 entry;
	__u64 program_header_offset;
	__u64 section_header_offset;
	__u32 flags;
	__u16 header_size;
	__u16 program_header_size;
	__u16 program_header_count;
	__u16 section_header_size;
	__u16 section_header_count;
	__u16 section_name_index;
} __attribute__((packed));

struct elf64_program_header {
	__u32 type;
	__u32 flags;
	__u64 offset;
	__u64 virtual_address;
	__u64 physical_address;
	__u64 file_size;
	__u64 memory_size;
	__u64 alignment;
} __attribute__((packed));

struct process_state {
	__u32 readable_markers;
	__u8 status;
};

struct known_release {
	__u64 version_offset;
	__u64 vm_name_offset;
	__u32 major;
	__u32 minor;
	__u32 update;
	__u32 build;
	__u8 supports_cgroups_v2;
	char marker[32];
	char version[32];
};

static const struct known_release releases[] = {
	{0xbe4f41, 0xbe4eac, 8, 0, 292, 10, 0,
	 "1.8.0_292-b10", "1.8.0_292-b10"},
	{0xd17add, 0xd179fd, 9, 0, 4, 11, 0, "9.0.4+11", "9.0.4+11"},
	{0xdb0a28, 0xdb095b, 10, 0, 2, 13, 0,
	 "10.0.2-adoptopenjdk+13", "10.0.2-adoptopenjdk+13"},
	{0x1066c15, 0x1066b3b, 11, 0, 11, 9, 0, "11.0.11+9", "11.0.11+9"},
	{0x10ca7b2, 0x10ca6d8, 12, 0, 2, 10, 0, "12.0.2+10", "12.0.2+10"},
	{0x11141ba, 0x11140e0, 13, 0, 2, 8, 0, "13.0.2+8", "13.0.2+8"},
	{0xf2f8c2, 0xf2f7e8, 14, 0, 2, 12, 0, "14.0.2+12", "14.0.2+12"},
	{0xf55fa2, 0xf55ec8, 15, 0, 2, 7, 1, "15.0.2+7", "15.0.2+7"},
	{0xffc7aa, 0xffc6d0, 16, 0, 1, 9, 1, "16.0.1+9", "16.0.1+9"},
};

_Static_assert(sizeof(releases) / sizeof(releases[0]) * 2 <= 32,
               "release marker mask capacity exceeded");

struct {
	__uint(type, BPF_MAP_TYPE_RINGBUF);
	__uint(max_entries, 1 << 20);
} jccf_events SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_LRU_HASH);
	__uint(max_entries, 16384);
	__type(key, struct process_key);
	__type(value, struct process_state);
} jccf_seen SEC(".maps");

_Static_assert(sizeof(struct finding_event) == 280,
               "finding event must match main.go");
_Static_assert(sizeof(struct elf64_header) == 64, "ELF64 header size");
_Static_assert(sizeof(struct elf64_program_header) == 56,
               "ELF64 program header size");

static __always_inline int
read_task(struct task_struct *task, __u64 address, void *buffer,
          __u32 size)
{
	return bpf_copy_from_user_task(buffer, size,
	                               (const void *)address, task, 0);
}

static __always_inline __u64
task_cgroup_id(struct task_struct *task)
{
	struct css_set *css = BPF_CORE_READ(task, cgroups);
	struct cgroup *cgroup = BPF_CORE_READ(css, dfl_cgrp);
	struct kernfs_node *node = BPF_CORE_READ(cgroup, kn);

	return BPF_CORE_READ(node, id);
}

static __always_inline int
is_libjvm(struct file *file)
{
	struct dentry *dentry = BPF_CORE_READ(file, f_path.dentry);
	const unsigned char *name = BPF_CORE_READ(dentry, d_name.name);
	char basename[16] = {};

	if (!name || bpf_probe_read_kernel_str(basename,
	                                       sizeof(basename), name) < 0)
		return 0;
	return bpf_strncmp(basename, sizeof(basename),
	                   "libjvm.so") == 0;
}

static __always_inline int
valid_elf64_x86_64(struct task_struct *task, __u64 address,
                    struct elf64_header *header)
{
	if (read_task(task, address, header, sizeof(*header)))
		return -1;
	if (header->ident[0] != 0x7f || header->ident[1] != 'E' ||
	    header->ident[2] != 'L' || header->ident[3] != 'F' ||
	    header->ident[4] != 2 || header->ident[5] != 1 ||
	    header->type != 3 || header->machine != 62 || header->version != 1)
		return 0;
	if (header->program_header_size !=
	    sizeof(struct elf64_program_header) ||
	    header->program_header_count == 0 ||
	    header->program_header_count > MAX_PROGRAM_HEADERS ||
	    header->program_header_offset > 4096)
		return 0;
	return 1;
}

static __always_inline int
marker_in_load(const struct elf64_program_header *program_header,
               __u64 offset, __u64 size)
{
	__u64 relative;

	if (program_header->type != 1 || !(program_header->flags & 4) ||
	    offset < program_header->offset)
		return 0;
	relative = offset - program_header->offset;
	return relative <= program_header->file_size &&
		size <= program_header->file_size - relative;
}

static __always_inline int
readable_marker_mask(struct task_struct *task,
                     const struct elf64_header *header,
                     __u64 program_headers_address, __u32 *mask)
{
	struct elf64_program_header program_header = {};
	int index;

	*mask = 0;
#pragma clang loop unroll(disable)
	for (index = 0; index < MAX_PROGRAM_HEADERS; index++) {
		__u64 address;
		int release_index;

		if (index >= header->program_header_count)
			break;
		address = program_headers_address +
			(__u64)index * header->program_header_size;
		if (read_task(task, address, &program_header,
		              sizeof(program_header)))
			return -1;
		if (program_header.type != 1 || !(program_header.flags & 4))
			continue;
#pragma clang loop unroll(full)
		for (release_index = 0;
		     release_index < sizeof(releases) / sizeof(releases[0]);
		     release_index++) {
			const struct known_release *release =
			    &releases[release_index];
			if (marker_in_load(&program_header,
			                   release->version_offset, 32))
				*mask |= 1U << (release_index * 2);
			if (marker_in_load(&program_header,
			                   release->vm_name_offset, 32))
				*mask |= 1U << (release_index * 2 + 1);
		}
	}
	return 0;
}

static __always_inline void
process_key_for_task(struct process_key *key, struct task_struct *task)
{
	key->start_time_ns = BPF_CORE_READ(task, start_time);
	key->cgroup_id = task_cgroup_id(task);
	key->tgid = BPF_CORE_READ(task, tgid);
}

static __always_inline void
set_process_fields(struct finding_event *event, struct task_struct *task)
{
	event->kernel_time_ns = bpf_ktime_get_ns();
	event->start_time_ns = BPF_CORE_READ(task, start_time);
	event->cgroup_id = task_cgroup_id(task);
	event->pid = BPF_CORE_READ(task, pid);
	event->tgid = BPF_CORE_READ(task, tgid);
}

static __always_inline int
emit_error(struct task_struct *task, __u32 error_code, __u32 major,
           const char *version, const char *vm_name, __u64 address,
           __u32 marker_mask)
{
	struct finding_event *event;

	event = bpf_ringbuf_reserve(&jccf_events, sizeof(*event), 0);
	if (!event)
		return -1;
	__builtin_memset(event, 0, sizeof(*event));
	set_process_fields(event, task);
	event->event_type = EVENT_ERROR;
	event->error_code = error_code;
	if (version) {
		event->major = major;
		event->minor = (__u32)address;
		event->update = (__u32)(address >> 32);
		event->build = marker_mask;
		__builtin_memcpy(event->version, version, 32);
		__builtin_memcpy(event->vendor, vm_name, 32);
	}
	switch (error_code) {
	case ERROR_NOT_ELF:
		__builtin_memcpy(event->evidence,
		                 "libjvm.so is not a readable ELF64 "
		                 "x86_64 shared object",
		                 sizeof("libjvm.so is not a readable "
		                        "ELF64 x86_64 shared object"));
		break;
	case ERROR_UNKNOWN_RELEASE:
		__builtin_memcpy(event->evidence,
		                 "ELF64 x86_64 libjvm.so did not match a "
		                 "pinned HotSpot release marker",
		                 sizeof("ELF64 x86_64 libjvm.so did not "
		                        "match a pinned HotSpot release "
		                        "marker"));
		break;
	}
	bpf_ringbuf_submit(event, 0);
	return 0;
}

static __always_inline int
emit_finding(struct task_struct *task, const struct known_release *release)
{
	struct finding_event *event;

	event = bpf_ringbuf_reserve(&jccf_events, sizeof(*event), 0);
	if (!event)
		return -1;
	__builtin_memset(event, 0, sizeof(*event));
	set_process_fields(event, task);
	event->major = release->major;
	event->minor = release->minor;
	event->update = release->update;
	event->build = release->build;
	event->event_type = EVENT_FINDING;
	event->hotspot = 1;
	event->support = release->supports_cgroups_v2 ?
	                 SUPPORT_SUPPORTED : SUPPORT_UNSUPPORTED;
	event->risk = release->supports_cgroups_v2 ?
	              RISK_NO_KNOWN_RISK : RISK_MEMORY_LIMIT;
	__builtin_memcpy(event->vendor, "AdoptOpenJDK",
	                 sizeof("AdoptOpenJDK"));
	__builtin_memcpy(event->version, release->version,
	                 sizeof(release->version));
	if (release->supports_cgroups_v2) {
		__builtin_memcpy(event->evidence,
		                 "ELF64 x86_64 HotSpot release marker; pinned "
		                 "build includes cgroups-v2 container support",
		                 sizeof("ELF64 x86_64 HotSpot release marker; "
		                        "pinned build includes cgroups-v2 "
		                        "container support"));
	} else {
		__builtin_memcpy(event->evidence,
		                 "ELF64 x86_64 HotSpot release marker; pinned "
		                 "build predates cgroups-v2 container support",
		                 sizeof("ELF64 x86_64 HotSpot release marker; "
		                        "pinned build predates cgroups-v2 "
		                        "container support"));
	}
	bpf_ringbuf_submit(event, 0);
	return 0;
}

static __always_inline int
inspect_loaded_vma(struct task_struct *task, struct vm_area_struct *vma,
                   struct process_state *state)
{
	char version[32] = {};
	char vm_name[32] = {};
	__u64 vm_start = BPF_CORE_READ(vma, vm_start);
	__u64 vm_end = BPF_CORE_READ(vma, vm_end);
	__u64 file_offset = BPF_CORE_READ(vma, vm_pgoff) << PAGE_SHIFT;
	__u64 vma_size = vm_end - vm_start;
	__u32 candidate_major = 0;
	__u64 candidate_address = 0;
	char candidate_version[32] = {};
	char candidate_vm_name[32] = {};
	int index;
	int candidate_found = 0;

	if (state->status != PROCESS_HEADER_VALID)
		return 0;
#pragma clang loop unroll(full)
	for (index = 0;
	     index < sizeof(releases) / sizeof(releases[0]); index++) {
		const struct known_release *release = &releases[index];
		__u32 marker_bits = 3U << (index * 2);
		__u64 version_offset, name_offset;
		__u64 version_address, name_address;

		if ((state->readable_markers & marker_bits) != marker_bits ||
		    release->version_offset < file_offset ||
		    release->vm_name_offset < file_offset)
			continue;
		version_offset = release->version_offset - file_offset;
		name_offset = release->vm_name_offset - file_offset;
		if (version_offset > vma_size ||
		    sizeof(version) > vma_size - version_offset ||
		    name_offset > vma_size ||
		    sizeof(vm_name) > vma_size - name_offset)
			continue;
		version_address = vm_start + version_offset;
		name_address = vm_start + name_offset;
		if (read_task(task, version_address, version,
		              sizeof(version)) ||
		    read_task(task, name_address, vm_name, sizeof(vm_name)))
			return 0;
		if (bpf_strncmp(version, sizeof(version),
		                release->marker) == 0 &&
		    bpf_strncmp(vm_name, sizeof(vm_name),
		                "OpenJDK 64-Bit Server VM") == 0) {
			if (emit_finding(task, release))
				return 0;
			state->status = PROCESS_DONE;
			return 1;
		}
		if (!candidate_found) {
			candidate_major = release->major;
			candidate_address = version_address;
			__builtin_memcpy(candidate_version, version,
			                 sizeof(candidate_version));
			__builtin_memcpy(candidate_vm_name, vm_name,
			                 sizeof(candidate_vm_name));
		}
		candidate_found = 1;
	}
	if (!candidate_found)
		return 0;
	if (emit_error(task, ERROR_UNKNOWN_RELEASE, candidate_major,
	               candidate_version, candidate_vm_name, candidate_address,
	               state->readable_markers))
		return 0;
	state->status = PROCESS_DONE;
	return 1;
}

static __always_inline void
inspect_vma(struct task_struct *task, struct vm_area_struct *vma)
{
	struct process_key key = {};
	struct elf64_header header = {};
	struct process_state *state;
	struct file *file;
	__u64 vm_start;
	__u64 vm_pgoff;
	__u32 marker_mask;
	int elf_valid;

	if (!task || !vma)
		return;
	if (BPF_CORE_READ(task, pid) != BPF_CORE_READ(task, tgid))
		return;
	file = BPF_CORE_READ(vma, vm_file);
	if (!file || !is_libjvm(file))
		return;
	vm_start = BPF_CORE_READ(vma, vm_start);
	vm_pgoff = BPF_CORE_READ(vma, vm_pgoff);
	process_key_for_task(&key, task);
	state = bpf_map_lookup_elem(&jccf_seen, &key);
	if (state && state->status == PROCESS_DONE)
		return;
	if (!state) {
		struct process_state initial = {.status = PROCESS_PENDING};
		if (bpf_map_update_elem(&jccf_seen, &key, &initial,
		                        BPF_NOEXIST))
			return;
		state = bpf_map_lookup_elem(&jccf_seen, &key);
		if (!state)
			return;
	}
	if (!vm_pgoff) {
		struct process_state updated = {};

		elf_valid = valid_elf64_x86_64(task, vm_start, &header);
		if (elf_valid < 0)
			return;
		if (elf_valid <= 0) {
			if (emit_error(task, ERROR_NOT_ELF, 0, 0, 0, 0, 0))
				return;
			state->status = PROCESS_DONE;
			return;
		}
		if (readable_marker_mask(task, &header,
		                vm_start + header.program_header_offset,
		                &marker_mask))
			return;
		updated.readable_markers = marker_mask;
		updated.status = PROCESS_HEADER_VALID;
		if (bpf_map_update_elem(&jccf_seen, &key, &updated, BPF_ANY))
			return;
		state = bpf_map_lookup_elem(&jccf_seen, &key);
		if (!state)
			return;
	}
	if (!state || state->status != PROCESS_HEADER_VALID)
		return;
	inspect_loaded_vma(task, vma, state);
}

SEC("iter.s/task_vma")
int
scan_task_vma(struct bpf_iter__task_vma *ctx)
{
	if (ctx->task && ctx->vma)
		inspect_vma(ctx->task, ctx->vma);
	return 0;
}

char LICENSE[] SEC("license") = "GPL";
