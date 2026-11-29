package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/link"
	"github.com/cilium/ebpf/ringbuf"
	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/proto"
)

const (
	findingSize = 280

	eventFinding = 0
	eventError   = 1

	supportUnknown     = 0
	supportSupported   = 1
	supportUnsupported = 2

	riskInsufficient = 0
	riskMemoryLimit  = 1
	riskNoKnownRisk  = 2
)

type finding struct {
	kernelTimeNS uint64
	startTimeNS  uint64
	cgroupID     uint64
	pid          uint32
	tgid         uint32
	major        uint32
	minor        uint32
	update       uint32
	build        uint32
	eventType    uint8
	hotspot      bool
	support      string
	risk         string
	errorCode    uint32
	vendor       string
	version      string
	evidence     string
}

type exporter struct {
	endpoint string
	cluster  string
	client   *http.Client
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "jccf:", err)
		os.Exit(1)
	}
}

func run() error {
	objectPath := flag.String("object", "fingerprint.o", "compiled eBPF object")
	endpoint := flag.String("otlp-endpoint", "http://host.lima.internal:4318", "OTLP/HTTP logs endpoint")
	cluster := flag.String("cluster", "jccf-134", "Kubernetes cluster identity")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return fingerprint(ctx, *objectPath, *endpoint, *cluster)
}

func fingerprint(ctx context.Context, objectPath, endpoint, cluster string) error {
	spec, err := ebpf.LoadCollectionSpec(objectPath)
	if err != nil {
		return fmt.Errorf("load eBPF object: %w", err)
	}
	collection, err := ebpf.NewCollection(spec)
	if err != nil {
		return fmt.Errorf("load eBPF programs: %w", err)
	}
	defer collection.Close()

	taskVMAs := collection.Programs["scan_task_vma"]
	if taskVMAs == nil {
		return errors.New("eBPF object has no scan_task_vma program")
	}
	taskVMAIterator, err := link.AttachIter(link.IterOptions{Program: taskVMAs})
	if err != nil {
		return fmt.Errorf("attach task_vma iterator: %w", err)
	}
	defer taskVMAIterator.Close()

	events := collection.Maps["jccf_events"]
	if events == nil {
		return errors.New("eBPF object has no events ring buffer")
	}
	reader, err := ringbuf.NewReader(events)
	if err != nil {
		return fmt.Errorf("open events ring buffer: %w", err)
	}
	defer reader.Close()
	go func() {
		<-ctx.Done()
		reader.Close()
	}()
	go scanTaskVMAs(ctx, taskVMAIterator)

	logs := exporter{
		endpoint: strings.TrimRight(endpoint, "/") + "/v1/logs",
		cluster:  cluster,
		client:   &http.Client{Timeout: 10 * time.Second},
	}
	return consumeFindings(ctx, reader, logs)
}

func scanTaskVMAs(ctx context.Context, iterator *link.Iter) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		file, err := iterator.Open()
		if err != nil {
			fmt.Fprintln(os.Stderr, "jccf: open task_vma iterator:", err)
		} else {
			if _, err := io.Copy(io.Discard, file); err != nil {
				fmt.Fprintln(os.Stderr, "jccf: scan task_vma iterator:", err)
			}
			if err := file.Close(); err != nil {
				fmt.Fprintln(os.Stderr, "jccf: close task_vma iterator:", err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func consumeFindings(ctx context.Context, reader *ringbuf.Reader, logs exporter) error {
	for {
		record, err := reader.Read()
		if err != nil {
			if errors.Is(err, ringbuf.ErrClosed) && ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("read eBPF ring buffer: %w", err)
		}
		item, err := decodeFinding(record.RawSample)
		if err != nil {
			return fmt.Errorf("decode eBPF finding: %w", err)
		}
		if err := logs.export(ctx, item); err != nil {
			return fmt.Errorf("export eBPF finding: %w", err)
		}
	}
}

func decodeFinding(raw []byte) (finding, error) {
	if len(raw) != findingSize {
		return finding{}, fmt.Errorf("finding length is %d, want %d", len(raw), findingSize)
	}
	item := finding{
		kernelTimeNS: binary.LittleEndian.Uint64(raw[0:8]),
		startTimeNS:  binary.LittleEndian.Uint64(raw[8:16]),
		cgroupID:     binary.LittleEndian.Uint64(raw[16:24]),
		pid:          binary.LittleEndian.Uint32(raw[24:28]),
		tgid:         binary.LittleEndian.Uint32(raw[28:32]),
		major:        binary.LittleEndian.Uint32(raw[32:36]),
		minor:        binary.LittleEndian.Uint32(raw[36:40]),
		update:       binary.LittleEndian.Uint32(raw[40:44]),
		build:        binary.LittleEndian.Uint32(raw[44:48]),
		eventType:    raw[48],
		hotspot:      raw[49] != 0,
		support:      supportName(raw[50]),
		risk:         riskName(raw[51]),
		errorCode:    binary.LittleEndian.Uint32(raw[52:56]),
		vendor:       cString(raw[56:88]),
		version:      cString(raw[88:152]),
		evidence:     cString(raw[152:280]),
	}
	if item.eventType != eventFinding && item.eventType != eventError {
		return finding{}, fmt.Errorf("unknown event type %d", item.eventType)
	}
	return item, nil
}

func cString(raw []byte) string {
	if end := bytes.IndexByte(raw, 0); end >= 0 {
		raw = raw[:end]
	}
	return string(raw)
}

func supportName(value uint8) string {
	switch value {
	case supportSupported:
		return "supported"
	case supportUnsupported:
		return "unsupported"
	default:
		return "unknown"
	}
}

func riskName(value uint8) string {
	switch value {
	case riskMemoryLimit:
		return "memory_limit"
	case riskNoKnownRisk:
		return "no_known_risk"
	default:
		return "insufficient_evidence"
	}
}

// task_struct.start_time is a CLOCK_MONOTONIC timestamp in nanoseconds since
// boot. It is a process identity component, not a Unix timestamp.
func processStartAttribute(value uint64) *commonpb.KeyValue {
	if value <= math.MaxInt64 {
		return intAttribute("jccf.process.start_time_ns", int64(value))
	}
	return stringAttribute("jccf.process.start_time_ns", strconv.FormatUint(value, 10))
}

func cgroupIDAttribute(value uint64) *commonpb.KeyValue {
	if value <= math.MaxInt64 {
		return intAttribute("jccf.cgroup.id", int64(value))
	}
	return stringAttribute("jccf.cgroup.id", fmt.Sprintf("0x%x", value))
}

func (e exporter) export(ctx context.Context, item finding) error {
	attributes := []*commonpb.KeyValue{
		intAttribute("process.pid", int64(item.tgid)),
		processStartAttribute(item.startTimeNS),
		cgroupIDAttribute(item.cgroupID),
	}
	eventName := "jccf.compatibility.predicted"
	severity := logspb.SeverityNumber_SEVERITY_NUMBER_INFO
	if item.eventType == eventError {
		eventName = "jccf.fingerprint.failed"
		severity = logspb.SeverityNumber_SEVERITY_NUMBER_ERROR
		attributes = append(attributes, intAttribute("jccf.error.code", int64(item.errorCode)))
	} else if item.eventType == eventFinding {
		if !item.hotspot {
			return errors.New("refusing compatibility prediction for a non-HotSpot finding")
		}
		attributes = append(attributes,
			stringAttribute("jccf.jvm.version", strings.ToValidUTF8(item.version, "�")),
			stringAttribute("jccf.jvm.vendor", strings.ToValidUTF8(item.vendor, "�")),
			stringAttribute("jccf.compatibility.status", item.support),
			stringAttribute("jccf.prediction.risk", item.risk),
			stringAttribute("jccf.fingerprint.evidence", item.evidence),
		)
	} else {
		return fmt.Errorf("unknown finding event type %d", item.eventType)
	}
	observedTime := uint64(time.Now().UnixNano())
	request := &collectorlogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				stringAttribute("service.name", "jccf"),
				stringAttribute("cluster", e.cluster),
			}},
			ScopeLogs: []*logspb.ScopeLogs{{
				Scope: &commonpb.InstrumentationScope{Name: "jccf"},
				LogRecords: []*logspb.LogRecord{{
					// The BPF timestamp uses the kernel monotonic clock. Without a
					// verified clock conversion, leave event time unset and record
					// the actual OTLP observation time here.
					ObservedTimeUnixNano: observedTime,
					EventName:            eventName,
					SeverityNumber:       severity,
					Attributes:           attributes,
				}},
			}},
		}},
	}
	return postLogs(ctx, e.client, e.endpoint, request)
}

func postLogs(ctx context.Context, client *http.Client, endpoint string, request *collectorlogspb.ExportLogsServiceRequest) error {
	body, err := proto.Marshal(request)
	if err != nil {
		return fmt.Errorf("marshal OTLP logs: %w", err)
	}
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
		if err != nil {
			return fmt.Errorf("create OTLP request: %w", err)
		}
		httpRequest.Header.Set("Content-Type", "application/x-protobuf")
		httpRequest.Header.Set("Accept", "application/x-protobuf")
		response, err := client.Do(httpRequest)
		if err == nil {
			responseBody, readErr := io.ReadAll(io.LimitReader(response.Body, 1<<20))
			response.Body.Close()
			if readErr == nil && response.StatusCode >= 200 && response.StatusCode < 300 {
				var result collectorlogspb.ExportLogsServiceResponse
				if err := proto.Unmarshal(responseBody, &result); err != nil {
					return fmt.Errorf("decode OTLP response: %w", err)
				}
				if result.GetPartialSuccess().GetRejectedLogRecords() != 0 {
					return fmt.Errorf("OTLP collector rejected %d log records: %s", result.GetPartialSuccess().GetRejectedLogRecords(), result.GetPartialSuccess().GetErrorMessage())
				}
				return nil
			}
			if readErr != nil {
				lastErr = readErr
			} else {
				lastErr = fmt.Errorf("OTLP HTTP status %s: %s", response.Status, string(responseBody))
			}
		} else {
			lastErr = err
		}
		if attempt < 2 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(attempt+1) * 250 * time.Millisecond):
			}
		}
	}
	return lastErr
}

func stringAttribute(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: value}}}
}

func intAttribute(key string, value int64) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: value}}}
}
