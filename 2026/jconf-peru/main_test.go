package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"mime"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	svg "github.com/ajstarks/svgo/float"
	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

const maxOTLPBodyBytes = 16 << 20
const workloadContainerName = "java"

type otlpReceiver struct {
	mu                   sync.RWMutex
	logs                 []*logspb.ResourceLogs
	metricRequests       []metricRequestObservation
	metricResourceCount  int
	metricDataPointCount int
	workingSetResources  map[metricResourceKey]struct{}
	sequence             uint64
	runStarted           time.Time
	runID                string
}

type metricRequestObservation struct {
	Sequence           uint64                      `json:"sequence"`
	HostReceivedUnixNS int64                       `json:"host_received_unix_nano"`
	HostElapsedNS      int64                       `json:"host_elapsed_since_run_start_ns"`
	DataPointCount     int                         `json:"data_point_count"`
	Resources          []metricResourceObservation `json:"resources,omitempty"`
	Points             []metricPointObservation    `json:"-"`
	DecodeError        string                      `json:"decode_error,omitempty"`
}

type metricResourceObservation struct {
	Cluster               string         `json:"cluster,omitempty"`
	RunID                 string         `json:"run_id,omitempty"`
	PodName               string         `json:"pod_name,omitempty"`
	PodUID                string         `json:"pod_uid,omitempty"`
	ContainerName         string         `json:"container_name,omitempty"`
	ContainerID           string         `json:"container_id,omitempty"`
	MetricDataPointCounts map[string]int `json:"metric_data_point_counts"`
	EarliestTimeUnixNano  uint64         `json:"earliest_time_unix_nano,omitempty"`
	LatestTimeUnixNano    uint64         `json:"latest_time_unix_nano,omitempty"`
}

type metricResourceKey struct {
	Cluster       string
	RunID         string
	PodName       string
	PodUID        string
	ContainerName string
	ContainerID   string
}

type metricPointObservation struct {
	Cluster       string `json:"cluster,omitempty"`
	RunID         string `json:"run_id,omitempty"`
	PodName       string `json:"pod_name,omitempty"`
	PodUID        string `json:"pod_uid,omitempty"`
	ContainerName string `json:"container_name,omitempty"`
	ContainerID   string `json:"container_id,omitempty"`
	Metric        string `json:"metric"`
	TimeUnixNano  uint64 `json:"time_unix_nano"`
	Value         int64  `json:"value"`
	ValueValid    bool   `json:"value_valid"`
}

func (receiver *otlpReceiver) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	var metricRequestIndex int
	if request.URL.Path == "/v1/metrics" {
		metricRequestIndex = receiver.beginMetricsRequest(time.Now())
	}
	if request.Method != http.MethodPost {
		if request.URL.Path == "/v1/metrics" {
			receiver.finishMetricsRequest(metricRequestIndex, nil, errors.New("metrics endpoint requires POST"))
		}
		http.Error(writer, "POST required", http.StatusMethodNotAllowed)
		return
	}
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/x-protobuf" {
		if request.URL.Path == "/v1/metrics" {
			receiver.finishMetricsRequest(metricRequestIndex, nil, errors.New("metrics endpoint requires application/x-protobuf"))
		}
		http.Error(writer, "application/x-protobuf required", http.StatusUnsupportedMediaType)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, maxOTLPBodyBytes))
	if err != nil {
		if request.URL.Path == "/v1/metrics" {
			receiver.finishMetricsRequest(metricRequestIndex, nil, err)
		}
		http.Error(writer, "invalid OTLP payload: "+err.Error(), http.StatusRequestEntityTooLarge)
		return
	}
	var response proto.Message
	switch request.URL.Path {
	case "/v1/logs":
		payload := &collectorlogspb.ExportLogsServiceRequest{}
		if err := proto.Unmarshal(body, payload); err != nil {
			http.Error(writer, "invalid OTLP logs protobuf: "+err.Error(), http.StatusBadRequest)
			return
		}
		receiver.mu.Lock()
		receiver.logs = append(receiver.logs, payload.GetResourceLogs()...)
		receiver.mu.Unlock()
		response = &collectorlogspb.ExportLogsServiceResponse{}
	case "/v1/metrics":
		payload := &collectormetricspb.ExportMetricsServiceRequest{}
		if err := proto.Unmarshal(body, payload); err != nil {
			receiver.finishMetricsRequest(metricRequestIndex, nil, err)
			http.Error(writer, "invalid OTLP metrics protobuf: "+err.Error(), http.StatusBadRequest)
			return
		}
		receiver.finishMetricsRequest(metricRequestIndex, payload.GetResourceMetrics(), nil)
		response = &collectormetricspb.ExportMetricsServiceResponse{}
	default:
		http.NotFound(writer, request)
		return
	}
	encoded, err := proto.Marshal(response)
	if err != nil {
		http.Error(writer, "encode OTLP response: "+err.Error(), http.StatusInternalServerError)
		return
	}
	writer.Header().Set("Content-Type", "application/x-protobuf")
	writer.WriteHeader(http.StatusOK)
	_, _ = writer.Write(encoded)
}

func (receiver *otlpReceiver) beginMetricsRequest(received time.Time) int {
	receiver.mu.Lock()
	defer receiver.mu.Unlock()
	receiver.sequence++
	index := len(receiver.metricRequests)
	elapsed := int64(0)
	if !receiver.runStarted.IsZero() {
		elapsed = received.Sub(receiver.runStarted).Nanoseconds()
	}
	receiver.metricRequests = append(receiver.metricRequests, metricRequestObservation{
		Sequence:           receiver.sequence,
		HostReceivedUnixNS: received.UnixNano(),
		HostElapsedNS:      elapsed,
	})
	return index
}

func (receiver *otlpReceiver) finishMetricsRequest(index int, resources []*metricspb.ResourceMetrics, decodeErr error) {
	receiver.mu.Lock()
	defer receiver.mu.Unlock()
	if index < 0 || index >= len(receiver.metricRequests) {
		return
	}
	request := &receiver.metricRequests[index]
	if decodeErr != nil {
		request.DecodeError = decodeErr.Error()
		return
	}
	resourceGroups := make(map[metricResourceKey]*metricResourceObservation)
	for _, resourceMetrics := range resources {
		resourceAttrs := resourceAttributes(resourceMetrics.GetResource())
		for _, scope := range resourceMetrics.GetScopeMetrics() {
			for _, metric := range scope.GetMetrics() {
				for _, point := range numberDataPoints(metric) {
					request.DataPointCount++
					attrs := mergeMetricAttributes(resourceAttrs, point.GetAttributes())
					metricName := metric.GetName()
					key := metricResourceKey{
						Cluster: stringValue(attrs["cluster"]), RunID: stringValue(attrs["jccf.run.id"]),
						PodName: podNameFromAttributes(attrs), PodUID: stringValue(attrs["k8s.pod.uid"]),
						ContainerName: stringValue(attrs["k8s.container.name"]), ContainerID: stringValue(attrs["container.id"]),
					}
					resource := resourceGroups[key]
					if resource == nil {
						resource = &metricResourceObservation{
							Cluster: key.Cluster, RunID: key.RunID, PodName: key.PodName, PodUID: key.PodUID,
							ContainerName: key.ContainerName, ContainerID: key.ContainerID,
							MetricDataPointCounts: make(map[string]int),
						}
						resourceGroups[key] = resource
					}
					resource.MetricDataPointCounts[metricName]++
					timestamp := point.GetTimeUnixNano()
					if timestamp > 0 && (resource.EarliestTimeUnixNano == 0 || timestamp < resource.EarliestTimeUnixNano) {
						resource.EarliestTimeUnixNano = timestamp
					}
					if timestamp > resource.LatestTimeUnixNano {
						resource.LatestTimeUnixNano = timestamp
					}
					if metricName != "container.memory.usage" && metricName != "container.memory.working_set" {
						continue
					}
					value, valid := numberDataPoint(point)
					if metricName == "container.memory.working_set" && valid && value >= 0 && timestamp > 0 && timestamp <= math.MaxInt64 {
						if receiver.workingSetResources == nil {
							receiver.workingSetResources = make(map[metricResourceKey]struct{})
						}
						receiver.workingSetResources[key] = struct{}{}
					}
					request.Points = append(request.Points, metricPointObservation{
						Cluster:       stringValue(attrs["cluster"]),
						RunID:         stringValue(attrs["jccf.run.id"]),
						PodName:       podNameFromAttributes(attrs),
						PodUID:        stringValue(attrs["k8s.pod.uid"]),
						ContainerName: stringValue(attrs["k8s.container.name"]),
						ContainerID:   stringValue(attrs["container.id"]),
						Metric:        metricName,
						TimeUnixNano:  timestamp,
						Value:         value,
						ValueValid:    valid,
					})
				}
			}
		}
	}
	keys := make([]metricResourceKey, 0, len(resourceGroups))
	for key := range resourceGroups {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		left, right := keys[i], keys[j]
		if left.Cluster != right.Cluster {
			return left.Cluster < right.Cluster
		}
		if left.PodUID != right.PodUID {
			return left.PodUID < right.PodUID
		}
		if left.PodName != right.PodName {
			return left.PodName < right.PodName
		}
		if left.ContainerName != right.ContainerName {
			return left.ContainerName < right.ContainerName
		}
		if left.ContainerID != right.ContainerID {
			return left.ContainerID < right.ContainerID
		}
		return left.RunID < right.RunID
	})
	for _, key := range keys {
		request.Resources = append(request.Resources, *resourceGroups[key])
	}
	receiver.metricResourceCount += len(resources)
	receiver.metricDataPointCount += request.DataPointCount
}

func (receiver *otlpReceiver) snapshot() ([]*logspb.ResourceLogs, []*metricspb.ResourceMetrics) {
	receiver.mu.RLock()
	defer receiver.mu.RUnlock()
	logs := append([]*logspb.ResourceLogs(nil), receiver.logs...)
	return logs, nil
}

func (receiver *otlpReceiver) metricIngestionSnapshot() []metricRequestObservation {
	receiver.mu.RLock()
	defer receiver.mu.RUnlock()
	requests := make([]metricRequestObservation, len(receiver.metricRequests))
	copy(requests, receiver.metricRequests)
	for index := range requests {
		requests[index].Points = append([]metricPointObservation(nil), receiver.metricRequests[index].Points...)
		requests[index].Resources = append([]metricResourceObservation(nil), receiver.metricRequests[index].Resources...)
		for resourceIndex := range requests[index].Resources {
			counts := make(map[string]int, len(requests[index].Resources[resourceIndex].MetricDataPointCounts))
			for metric, count := range requests[index].Resources[resourceIndex].MetricDataPointCounts {
				counts[metric] = count
			}
			requests[index].Resources[resourceIndex].MetricDataPointCounts = counts
		}
	}
	return requests
}

func (receiver *otlpReceiver) hasWorkingSetSample(cluster, runID, podName, podUID, containerID string) bool {
	expectedContainerID := normalizeContainerID(containerID)
	receiver.mu.RLock()
	defer receiver.mu.RUnlock()
	for identity := range receiver.workingSetResources {
		if identity.Cluster != cluster || identity.RunID != runID || identity.PodName != podName ||
			identity.PodUID != podUID || identity.ContainerName != workloadContainerName {
			continue
		}
		observedContainerID := normalizeContainerID(identity.ContainerID)
		if expectedContainerID != "" && observedContainerID != "" && observedContainerID != expectedContainerID {
			continue
		}
		return true
	}
	return false
}

func numberDataPoints(metric *metricspb.Metric) []*metricspb.NumberDataPoint {
	if metric == nil || metric.GetGauge() == nil {
		return nil
	}
	return metric.GetGauge().GetDataPoints()
}

func mergeMetricAttributes(resourceAttrs map[string]*commonpb.AnyValue, attributes []*commonpb.KeyValue) map[string]*commonpb.AnyValue {
	merged := make(map[string]*commonpb.AnyValue, len(resourceAttrs)+len(attributes))
	for key, value := range resourceAttrs {
		merged[key] = value
	}
	for _, attribute := range attributes {
		merged[attribute.GetKey()] = attribute.GetValue()
	}
	return merged
}

func resourceAttributes(resource *resourcepb.Resource) map[string]*commonpb.AnyValue {
	attributes := make(map[string]*commonpb.AnyValue)
	if resource == nil {
		return attributes
	}
	for _, attribute := range resource.GetAttributes() {
		if attribute != nil && attribute.GetKey() != "" {
			attributes[attribute.GetKey()] = attribute.GetValue()
		}
	}
	return attributes
}

func recordAttributes(record *logspb.LogRecord) map[string]*commonpb.AnyValue {
	attributes := make(map[string]*commonpb.AnyValue)
	if record == nil {
		return attributes
	}
	for _, attribute := range record.GetAttributes() {
		if attribute != nil && attribute.GetKey() != "" {
			attributes[attribute.GetKey()] = attribute.GetValue()
		}
	}
	return attributes
}

func stringValue(value *commonpb.AnyValue) string {
	if value == nil {
		return ""
	}
	return value.GetStringValue()
}

func intValue(value *commonpb.AnyValue) (int64, bool) {
	if value == nil {
		return 0, false
	}
	number, ok := value.GetValue().(*commonpb.AnyValue_IntValue)
	if !ok {
		return 0, false
	}
	return number.IntValue, true
}

func TestDecodeFinding(t *testing.T) {
	raw := make([]byte, findingSize)
	binary.LittleEndian.PutUint64(raw[0:8], 123)
	binary.LittleEndian.PutUint64(raw[8:16], 456)
	binary.LittleEndian.PutUint64(raw[16:24], 789)
	binary.LittleEndian.PutUint32(raw[24:28], 17)
	binary.LittleEndian.PutUint32(raw[28:32], 18)
	binary.LittleEndian.PutUint32(raw[32:36], 17)
	binary.LittleEndian.PutUint32(raw[40:44], 2)
	binary.LittleEndian.PutUint32(raw[44:48], 3)
	raw[48] = eventFinding
	raw[49] = 1
	raw[50] = supportUnsupported
	raw[51] = riskMemoryLimit
	copy(raw[56:88], "Eclipse Adoptium")
	copy(raw[88:152], "12.0.2+10")
	copy(raw[152:280], "ELF version metadata")

	item, err := decodeFinding(raw)
	if err != nil {
		t.Fatal(err)
	}
	if item.kernelTimeNS != 123 || item.startTimeNS != 456 || item.cgroupID != 789 {
		t.Fatalf("identity fields were decoded incorrectly: %+v", item)
	}
	if item.pid != 17 || item.tgid != 18 || item.hotspot != true {
		t.Fatalf("process fields were decoded incorrectly: %+v", item)
	}
	if item.vendor != "Eclipse Adoptium" || item.version != "12.0.2+10" || item.evidence != "ELF version metadata" {
		t.Fatalf("text fields were decoded incorrectly: %+v", item)
	}
	if item.support != "unsupported" || item.risk != "memory_limit" {
		t.Fatalf("classification fields were decoded incorrectly: %+v", item)
	}

	if _, err := decodeFinding(raw[:len(raw)-1]); err == nil {
		t.Fatal("decodeFinding accepted a truncated record")
	}
	raw[48] = 99
	if _, err := decodeFinding(raw); err == nil {
		t.Fatal("decodeFinding accepted an unknown event type")
	}
}

func TestOTLPReceiver(t *testing.T) {
	receiver := &otlpReceiver{}
	server := httptest.NewServer(receiver)
	defer server.Close()

	request := &collectorlogspb.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{stringAttribute("cluster", "jccf-134")}},
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{
			TimeUnixNano: 1234,
			Body:         &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "finding"}},
			Attributes:   []*commonpb.KeyValue{intAttribute("process.pid", 42)},
		}}}},
	}}}
	body, err := proto.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.Post(server.URL+"/v1/logs", "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/logs returned %s", response.Status)
	}

	logs, metrics := receiver.snapshot()
	if len(logs) != 1 || len(metrics) != 0 {
		t.Fatalf("snapshot counts = (%d logs, %d metrics), want (1, 0)", len(logs), len(metrics))
	}
	if got := stringValue(resourceAttributes(logs[0].GetResource())["cluster"]); got != "jccf-134" {
		t.Fatalf("cluster attribute = %q, want jccf-134", got)
	}
	record := logs[0].GetScopeLogs()[0].GetLogRecords()[0]
	if record.GetTimeUnixNano() != 1234 || stringValue(record.GetBody()) != "finding" {
		t.Fatalf("log fields were not preserved: %v", record)
	}
	if got, ok := intValue(recordAttributes(record)["process.pid"]); !ok || got != 42 {
		t.Fatalf("process.pid = (%d, %v), want (42, true)", got, ok)
	}
}

func TestOTLPReceiverRejectsMalformedRequests(t *testing.T) {
	receiver := &otlpReceiver{}
	server := httptest.NewServer(receiver)
	defer server.Close()

	cases := []struct {
		name        string
		method      string
		path        string
		contentType string
		body        string
		status      int
	}{
		{name: "method", method: http.MethodGet, path: "/v1/logs", status: http.StatusMethodNotAllowed},
		{name: "content type", method: http.MethodPost, path: "/v1/logs", contentType: "application/json", status: http.StatusUnsupportedMediaType},
		{name: "malformed protobuf", method: http.MethodPost, path: "/v1/logs", contentType: "application/x-protobuf", body: "not protobuf", status: http.StatusBadRequest},
		{name: "unknown path", method: http.MethodPost, path: "/unknown", contentType: "application/x-protobuf", status: http.StatusNotFound},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			request, err := http.NewRequest(testCase.method, server.URL+testCase.path, strings.NewReader(testCase.body))
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Content-Type", testCase.contentType)
			response, err := server.Client().Do(request)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != testCase.status {
				t.Fatalf("status = %d, want %d", response.StatusCode, testCase.status)
			}
		})
	}
}

const (
	workNamespace        = "jccf"
	memoryLimit          = int64(256 << 20)
	allocationCeiling    = int64(512 << 20)
	allocationChunk      = int64(256 << 10)
	allocationStep       = int64(8 << 20)
	allocationIntervalMS = 25
	allocationHoldMS     = 1250
	predictionSeconds    = 45
	workloadSeconds      = 120
	targetActiveSamples  = 2500
	collectorImage       = "otel/opentelemetry-collector-contrib:0.165.0"
	collectorDigest      = "sha256:e40d61f10c9a617cca1ffd1be4d7e2b3a4b0f0001798ff07e58cabe82e618cea"
)

type javaFixture struct {
	Major   int    `json:"major"`
	Image   string `json:"image"`
	Digest  string `json:"digest"`
	Archive string `json:"-"`
}

var javaFixtures = []javaFixture{
	{Major: 8, Image: "docker.io/library/adoptopenjdk:8u292-b10-jdk-hotspot", Digest: "sha256:cb26824ba0a8c645ed41295be1dd5039a08aef1bc7b7797fdb6719ca0f40ef8d"},
	{Major: 9, Image: "docker.io/adoptopenjdk/openjdk9:jdk-9.0.4.11-alpine", Digest: "sha256:0290c55ce1d8c111c7a30681456ce64fc50b1f1f814ac3bb0c228ae71b4bf4df"},
	{Major: 10, Image: "docker.io/adoptopenjdk/openjdk10:jdk-10.0.2.13", Digest: "sha256:dde591d37a021d609f606b1139f2489802b03a62c5d1a8c2e0f845a579a6c92c"},
	{Major: 11, Image: "docker.io/amd64/adoptopenjdk:11.0.11_9-jdk-hotspot", Digest: "sha256:2e491ec90eb6b438e172b486ce0ef221043e38472e35a5b8418db583800e1e8e"},
	{Major: 12, Image: "docker.io/adoptopenjdk/openjdk12:jdk-12.0.2_10", Digest: "sha256:7297b7e02f7c94713bc8664c819e8a4af3552459ec9d7aeae2466ea718f5ecf3"},
	{Major: 13, Image: "docker.io/adoptopenjdk/openjdk13:jdk-13.0.2_8-ubuntu", Digest: "sha256:6dd6503a2a84cd72f0b8a4727cafc5873cd51aad5978502411e166518fcf4fd3"},
	{Major: 14, Image: "docker.io/adoptopenjdk/openjdk14:jdk-14.0.2_12-ubuntu-slim", Digest: "sha256:f565827dc05afeafc1dfbe4890fdb70d96c02cdeee968d07f9a6bdf1d5e5b006"},
	{Major: 15, Image: "docker.io/library/adoptopenjdk:15.0.2_7-jdk-hotspot", Digest: "sha256:e7d2827bad7f63bfc6c8000a90696746fafe1097d96875e23566486639b10820"},
	{Major: 16, Image: "docker.io/library/adoptopenjdk:16.0.1_9-jdk-hotspot", Digest: "sha256:f872bb02bbb761d09d3b96fbd2140ea24173651da14de39db23185e522531f8d"},
}

type findingObservation struct {
	PID                  int64
	StartTimeNS          uint64
	CgroupID             string
	Version              string
	Vendor               string
	Support              string
	Risk                 string
	Evidence             string
	ObservedTimeUnixNano int64
}

type fingerprintErrorObservation struct {
	PID         int64
	StartTimeNS uint64
	CgroupID    string
	ErrorCode   int64
}

type runtimeIdentity struct {
	Fixture     string
	StartTimeNS uint64
	ToleranceNS uint64
}

type memorySample struct {
	Timestamp           int64
	Usage               int64
	HasUsage            bool
	Working             int64
	PodUID              string
	Container           string
	ContainerID         string
	ArrivalSequence     uint64
	HostReceivedUnixNS  int64
	HostElapsedSinceRun int64
}

type podObservation struct {
	UID               string
	Phase             string
	RestartCount      int32
	ContainerStartNS  int64
	TerminationReason string
	TerminationUnixNS int64
	ExitCode          *int32
	OOMKilled         *bool
}

type fixtureEvidence struct {
	Finding          *findingObservation
	FingerprintError *fingerprintErrorObservation
	Diagnostic       reportDiagnostic
	Samples          []memorySample
	MemoryQuality    reportMemoryQuality
	Pod              podObservation
	LimitBytes       int64
}

type reportJVM struct {
	IdentitySource string `json:"identity_source"`
	Version        string `json:"version"`
	Vendor         string `json:"vendor"`
	Architecture   string `json:"architecture"`
	VMName         string `json:"vm_name"`
	HotSpot        bool   `json:"hotspot"`
}

type reportPrediction struct {
	Support              string `json:"support,omitempty"`
	Risk                 string `json:"risk,omitempty"`
	Evidence             string `json:"evidence"`
	ObservedTimeUnixNano int64  `json:"observed_time_unix_nano,omitempty"`
	ProcessStartTimeNS   uint64 `json:"process_start_time_ns,omitempty"`
	CgroupID             string `json:"cgroup_id,omitempty"`
	FingerprintErrorCode *int64 `json:"fingerprint_error_code,omitempty"`
}

type reportDiagnostic struct {
	Source                    string   `json:"source"`
	Command                   string   `json:"command,omitempty"`
	PID                       int      `json:"pid,omitempty"`
	K3sVersion                string   `json:"k3s_version,omitempty"`
	Cgroups                   string   `json:"cgroups,omitempty"`
	Architecture              string   `json:"architecture,omitempty"`
	Success                   bool     `json:"success"`
	FailureReason             string   `json:"failure_reason,omitempty"`
	MaxHeapBytes              *int64   `json:"max_heap_bytes"`
	MaxHeapOrigin             string   `json:"max_heap_origin,omitempty"`
	ContainerMemoryLimitBytes int64    `json:"container_memory_limit_bytes"`
	MatchedConfiguration      bool     `json:"matched_configuration"`
	ExplicitHeapFlags         []string `json:"explicit_heap_flags,omitempty"`
}

type reportObservation struct {
	PodUID                     string               `json:"pod_uid,omitempty"`
	ContainerMemoryLimitBytes  int64                `json:"container_memory_limit_bytes"`
	MaxWorkingSetBytes         *int64               `json:"max_observed_working_set_bytes"`
	MemoryUsageBytes           *int64               `json:"max_observed_memory_usage_bytes"`
	OOMKilled                  *bool                `json:"oom_killed"`
	ExitCode                   *int32               `json:"exit_code"`
	TerminationReason          *string              `json:"termination_reason"`
	ContainerStartTimeUnixNano int64                `json:"container_start_time_unix_nano,omitempty"`
	TerminationTimeUnixNano    int64                `json:"termination_time_unix_nano,omitempty"`
	PodPhase                   string               `json:"pod_phase"`
	RestartCount               int32                `json:"restart_count"`
	MemorySamples              int                  `json:"memory_samples"`
	DistinctWorkingSetValues   int                  `json:"working_set_distinct_values"`
	LateMemorySamples          int                  `json:"post_termination_samples_discarded,omitempty"`
	RawMemorySamples           []reportMemorySample `json:"memory_samples_raw,omitempty"`
	ObservedSamplingIntervalMS int                  `json:"observed_sampling_interval_ms"`
	ObservedSamplesPerMinute   float64              `json:"observed_samples_per_minute"`
	MemoryPercentageDefinition string               `json:"memory_percentage_definition"`
}

type reportMemoryQuality struct {
	SampleCount                      int     `json:"sample_count"`
	DistinctValues                   int     `json:"distinct_values"`
	CoverageRatio                    float64 `json:"coverage_ratio"`
	LargestGapMS                     int64   `json:"largest_gap_ms"`
	GapsOver3s                       int     `json:"gaps_over_3s"`
	TimestampRegressions             int     `json:"timestamp_regressions"`
	IdenticalDuplicates              int     `json:"identical_duplicates"`
	ConflictingDuplicates            int     `json:"conflicting_duplicates"`
	DiscardedInvalidLifecycleSamples int     `json:"discarded_invalid_lifecycle_samples"`
	AcceptedInvalidLifecycleSamples  int     `json:"accepted_invalid_lifecycle_samples"`
	SamplesBeforeContainerStart      int     `json:"samples_before_container_start"`
	SamplesAfterTermination          int     `json:"samples_after_termination"`
	InvalidMeasurements              int     `json:"invalid_measurements"`
	PodIdentityAmbiguity             int     `json:"pod_identity_ambiguity"`
	CollectorRestarts                int32   `json:"collector_restarts"`
	CollectorRestartFree             bool    `json:"collector_restart_free"`
	CollectorLogsAvailable           bool    `json:"collector_logs_available"`
	CollectorExportFailures          int     `json:"collector_export_failures"`
	CollectorExportErrorFree         bool    `json:"collector_export_error_free"`
	GuestVMAvailable                 bool    `json:"guest_vm_available"`
	GuestClockStable                 bool    `json:"guest_clock_stable"`
	SuitableForDistribution          bool    `json:"suitable_for_distribution"`
}

type reportMemorySample struct {
	TimestampUnixNano  int64  `json:"timestamp_unix_nano"`
	HostReceivedUnixNS int64  `json:"host_received_unix_nano"`
	HostElapsedNS      int64  `json:"host_elapsed_since_run_start_ns"`
	ArrivalSequence    uint64 `json:"arrival_sequence"`
	PodUID             string `json:"pod_uid,omitempty"`
	ContainerName      string `json:"container_name,omitempty"`
	ContainerID        string `json:"container_id,omitempty"`
	WorkingSetBytes    int64  `json:"working_set_bytes"`
	MemoryUsageBytes   int64  `json:"memory_usage_bytes,omitempty"`
	MemoryUsagePresent bool   `json:"memory_usage_present"`
	MemoryLimitBytes   int64  `json:"memory_limit_bytes"`
}

type reportDistribution struct {
	Replicate                 int                      `json:"replicate"`
	Phase                     string                   `json:"phase"`
	SampleCount               int                      `json:"sample_count"`
	TargetSampleCount         int                      `json:"target_sample_count"`
	TargetReached             bool                     `json:"target_reached"`
	MeanUtilizationPercent    float64                  `json:"mean_utilization_percent,omitempty"`
	MaximumUtilizationPercent float64                  `json:"max_utilization_percent,omitempty"`
	MValue                    *float64                 `json:"mvalue,omitempty"`
	MValueBandwidthPercent    float64                  `json:"mvalue_bandwidth_percentage_points,omitempty"`
	MValueByBandwidth         []reportModalityEstimate `json:"mvalue_by_bandwidth,omitempty"`
}

type reportModalityEstimate struct {
	BandwidthPercentagePoints float64 `json:"bandwidth_percentage_points"`
	MValue                    float64 `json:"mvalue"`
}

type reportVisualization struct {
	Method                     string    `json:"method"`
	Metric                     string    `json:"metric"`
	Phase                      string    `json:"phase"`
	PhaseStartSeconds          int       `json:"phase_start_seconds"`
	BandwidthPercentagePoints  float64   `json:"bandwidth_percentage_points"`
	ModalityBandwidths         []float64 `json:"modality_bandwidths_percentage_points"`
	GridPoints                 int       `json:"grid_points"`
	MinimumDomainMaxPercent    float64   `json:"minimum_domain_max_percent"`
	DomainExtensionStepPercent float64   `json:"domain_extension_step_percent"`
	WithinRowDensityScaling    bool      `json:"within_row_density_scaling"`
	CurveSuppressionFraction   float64   `json:"curve_suppression_fraction"`
	DensityWeighting           string    `json:"density_weighting"`
	Sorting                    string    `json:"sorting"`
	OverlapFactor              float64   `json:"overlap_factor"`
	OutlierPolicy              string    `json:"outlier_policy"`
	ShowAxes                   bool      `json:"show_axes"`
	ShowGrid                   bool      `json:"show_grid"`
	ShowRugMarks               bool      `json:"show_rug_marks"`
	RightLabel                 string    `json:"right_label"`
	SampleSource               string    `json:"sample_source"`
	SamplingFrequencyHz        int       `json:"sampling_frequency_hz"`
	DecorativeColorPolicy      string    `json:"decorative_color_policy"`
	Artifacts                  []string  `json:"artifacts"`
	AnalysisError              string    `json:"analysis_error,omitempty"`
}

type reportWorkload struct {
	Pods                        int    `json:"pods"`
	MemoryLimitBytes            int64  `json:"memory_limit_bytes"`
	SamplingIntervalMS          int    `json:"sampling_interval_ms"`
	RequestedSamplingIntervalMS int    `json:"requested_sampling_interval_ms"`
	EffectiveSamplingIntervalMS int    `json:"effective_sampling_interval_ms"`
	DurationSeconds             int    `json:"duration_seconds"`
	PredictionWindowSecs        int    `json:"prediction_window_seconds"`
	AllocationCeiling           int64  `json:"allocation_ceiling_bytes"`
	AllocationTarget            string `json:"allocation_target_policy"`
	AllocationPattern           string `json:"allocation_pattern"`
	AllocationChunk             int64  `json:"allocation_chunk_bytes"`
	AllocationIntervalMS        int    `json:"allocation_interval_ms"`
	AllocationStepBytes         int64  `json:"allocation_step_bytes"`
	AllocationHoldMS            int    `json:"allocation_hold_ms"`
	TargetActiveSamples         int    `json:"target_active_samples"`
}

type fixtureResult struct {
	Fixture       string              `json:"fixture"`
	Image         string              `json:"image"`
	Digest        string              `json:"digest"`
	JVM           reportJVM           `json:"jvm"`
	Prediction    reportPrediction    `json:"prediction"`
	Diagnostic    reportDiagnostic    `json:"diagnostic"`
	Observation   reportObservation   `json:"observation"`
	MemoryQuality reportMemoryQuality `json:"memory_quality"`
	Distribution  *reportDistribution `json:"distribution,omitempty"`
	Evaluation    string              `json:"evaluation"`
}

type environmentReport struct {
	Architecture string           `json:"architecture"`
	Present      phaseEnvironment `json:"present"`
	Future       phaseEnvironment `json:"future"`
}

type phaseEnvironment struct {
	K3s     string `json:"k3s"`
	Kernel  string `json:"kernel"`
	Cgroups string `json:"cgroups"`
	JCCF    bool   `json:"jccf"`
}

type experimentReport struct {
	SchemaVersion                  int                          `json:"schema_version"`
	Run                            reportRun                    `json:"run"`
	Experiment                     string                       `json:"experiment"`
	ProcessStartTimeClockDomain    string                       `json:"process_start_time_clock_domain"`
	OK                             bool                         `json:"experiment_ok"`
	MemoryQualityOK                bool                         `json:"memory_quality_ok"`
	Environment                    environmentReport            `json:"environment"`
	Workload                       reportWorkload               `json:"workload"`
	Visualization                  reportVisualization          `json:"visualization"`
	FutureObservationStartUnixNano int64                        `json:"future_observation_start_unix_nano,omitempty"`
	Findings                       int                          `json:"findings_received"`
	Results                        []fixtureResult              `json:"results"`
	Summary                        map[string]int               `json:"summary"`
	Issues                         []string                     `json:"methodology_issues,omitempty"`
	MemoryQualityIssues            []string                     `json:"memory_quality_issues,omitempty"`
	MetricIngestion                []metricRequestObservation   `json:"metric_ingestion_diagnostics,omitempty"`
	MetricDelivery                 metricDeliverySummary        `json:"metric_delivery_summary"`
	SharedTimestampGaps            []sharedTimestampGap         `json:"shared_timestamp_gaps,omitempty"`
	ClockDiagnostics               []clusterClockDiagnostics    `json:"clock_diagnostics,omitempty"`
	SamplingEvaluation             *samplingFrequencyEvaluation `json:"sampling_frequency_evaluation,omitempty"`
}

type reportRun struct {
	ID                    string `json:"id"`
	SourceDigest          string `json:"source_digest"`
	CollectorConfigDigest string `json:"collector_config_digest"`
	CollectorImage        string `json:"collector_image"`
	CollectorDigest       string `json:"collector_image_digest"`
}

type sharedTimestampGap struct {
	StartUnixNano int64    `json:"start_unix_nano"`
	EndUnixNano   int64    `json:"end_unix_nano"`
	Fixtures      []string `json:"fixtures"`
}

type metricDeliverySummary struct {
	RequestCount                    int    `json:"request_count"`
	DataPointCount                  int    `json:"data_point_count"`
	DecodeErrors                    int    `json:"decode_errors"`
	LargestHostInterarrivalGapMS    int64  `json:"largest_host_interarrival_gap_ms"`
	HostArrivalTimestampRegressions int    `json:"host_arrival_timestamp_regressions"`
	LargestApparentSourceLagMS      int64  `json:"largest_apparent_source_lag_ms"`
	ApparentSourceLagsOver3s        int    `json:"apparent_source_lags_over_3s"`
	NegativeApparentSourceLags      int    `json:"negative_apparent_source_lags"`
	SourceTimestampRegressions      int    `json:"source_timestamp_regressions"`
	Note                            string `json:"note"`
}

type guestClockSnapshot struct {
	HostWallUnixNS       int64    `json:"host_wall_unix_nano"`
	HostElapsedSinceRun  int64    `json:"host_elapsed_since_run_start_ns"`
	GuestWallUnixNS      int64    `json:"guest_wall_unix_nano"`
	GuestUptimeSeconds   float64  `json:"guest_boot_relative_uptime_seconds"`
	K3sServiceRestarts   int32    `json:"k3s_service_restart_count"`
	GuestNTPEnabled      bool     `json:"guest_ntp_enabled"`
	GuestTimeSyncService string   `json:"guest_time_sync_service_state"`
	VMAvailable          bool     `json:"vm_available"`
	FailureReason        string   `json:"failure_reason,omitempty"`
	JournalEvidence      []string `json:"journal_evidence,omitempty"`
	JournalFailureReason string   `json:"journal_failure_reason,omitempty"`
}

type clusterClockDiagnostics struct {
	Cluster                               string             `json:"cluster"`
	Start                                 guestClockSnapshot `json:"start"`
	End                                   guestClockSnapshot `json:"end"`
	MeasurementStart                      guestClockSnapshot `json:"measurement_start"`
	MeasurementEnd                        guestClockSnapshot `json:"measurement_end"`
	GuestNTPDisabled                      bool               `json:"guest_ntp_disabled"`
	LimaClockSyncEvents                   []string           `json:"lima_clock_sync_events,omitempty"`
	LimaClockSyncLogError                 string             `json:"lima_clock_sync_log_error,omitempty"`
	HostWallDeltaNS                       int64              `json:"host_wall_delta_ns"`
	GuestWallVsHostWallDeltaNS            int64              `json:"guest_wall_vs_host_wall_delta_ns"`
	GuestWallDeltaNS                      int64              `json:"guest_wall_delta_ns"`
	GuestUptimeDeltaNS                    int64              `json:"guest_uptime_delta_ns"`
	HostMonotonicDeltaNS                  int64              `json:"host_monotonic_delta_ns"`
	GuestWallVsUptimeDeltaNS              int64              `json:"guest_wall_vs_uptime_delta_ns"`
	GuestUptimeVsHostDeltaNS              int64              `json:"guest_uptime_vs_host_delta_ns"`
	MeasurementHostWallDeltaNS            int64              `json:"measurement_host_wall_delta_ns"`
	MeasurementGuestWallDeltaNS           int64              `json:"measurement_guest_wall_delta_ns"`
	MeasurementGuestUptimeDeltaNS         int64              `json:"measurement_guest_uptime_delta_ns"`
	MeasurementHostMonotonicDeltaNS       int64              `json:"measurement_host_monotonic_delta_ns"`
	MeasurementGuestWallVsHostWallDeltaNS int64              `json:"measurement_guest_wall_vs_host_wall_delta_ns"`
	MeasurementGuestWallVsUptimeDeltaNS   int64              `json:"measurement_guest_wall_vs_uptime_delta_ns"`
	MeasurementGuestUptimeVsHostDeltaNS   int64              `json:"measurement_guest_uptime_vs_host_delta_ns"`
	CollectorRestartCountAtStart          int32              `json:"collector_restart_count_at_start"`
	CollectorRestartCountAtEnd            int32              `json:"collector_restart_count_at_end"`
	CollectorRestartsDuringRun            int32              `json:"collector_restarts_during_run"`
	CollectorRestartsDuringMeasurement    int32              `json:"collector_restarts_during_measurement"`
	CollectorExportFailureCount           int                `json:"collector_export_failure_count"`
	CollectorExportFailureLines           []string           `json:"collector_export_failure_lines,omitempty"`
	CollectorLogFailure                   string             `json:"collector_log_failure,omitempty"`
	KubeletRestartsDuringRun              int32              `json:"kubelet_restarts_during_run"`
	KubeletRestartsDuringMeasurement      int32              `json:"kubelet_restarts_during_measurement"`
	Interpretation                        string             `json:"interpretation"`
}

type calibrationPoint struct {
	TimestampUnixNS         int64             `json:"timestamp_unix_nano"`
	GuestUptimeSeconds      float64           `json:"guest_boot_relative_uptime_seconds"`
	MemoryCurrentBytes      int64             `json:"memory_current_bytes"`
	MemoryStatBytes         map[string]int64  `json:"memory_stat_bytes"`
	InactiveFileBytes       int64             `json:"inactive_file_bytes"`
	WorkingSetEstimateBytes int64             `json:"working_set_estimate_bytes"`
	MemoryEventsLocal       map[string]uint64 `json:"memory_events_local"`
}

type kubeletCalibrationPoint struct {
	TimestampUnixNS int64  `json:"timestamp_unix_nano"`
	UsageBytes      uint64 `json:"usage_bytes"`
	WorkingSetBytes uint64 `json:"working_set_bytes"`
}

type cadvisorCalibrationPoint struct {
	HostReceivedUnixNS int64  `json:"host_received_unix_nano"`
	SourceTimestampNS  int64  `json:"source_timestamp_unix_nano,omitempty"`
	SourceTimestampSet bool   `json:"source_timestamp_present"`
	PodName            string `json:"pod_name"`
	ContainerName      string `json:"container_name"`
	ContainerID        string `json:"container_id,omitempty"`
	WorkingSetBytes    int64  `json:"working_set_bytes"`
}

type calibrationProcessSnapshot struct {
	KubeletCPUTicks   int64
	CollectorCPUTicks int64
	KubeletRSSBytes   int64
	CollectorRSSBytes int64
	TicksPerSecond    int64
}

type otlpCalibrationPoint struct {
	TimestampUnixNS int64 `json:"timestamp_unix_nano"`
	HostReceivedNS  int64 `json:"host_received_unix_nano"`
	WorkingSetBytes int64 `json:"working_set_bytes"`
	UsageBytes      int64 `json:"usage_bytes,omitempty"`
	UsagePresent    bool  `json:"usage_present"`
}

type samplingCalibration struct {
	CollectionIntervalMS          int                        `json:"collection_interval_ms"`
	PodName                       string                     `json:"pod_name"`
	PodUID                        string                     `json:"pod_uid,omitempty"`
	Image                         string                     `json:"image"`
	ImageDigest                   string                     `json:"image_digest"`
	MemoryLimitBytes              int64                      `json:"memory_limit_bytes"`
	ContainerStartUnixNS          int64                      `json:"container_start_unix_nano,omitempty"`
	TerminationReason             string                     `json:"termination_reason,omitempty"`
	TerminationUnixNS             int64                      `json:"termination_unix_nano,omitempty"`
	KernelSamples                 []calibrationPoint         `json:"kernel_samples"`
	KubeletSamples                []kubeletCalibrationPoint  `json:"kubelet_stats_summary_samples"`
	CadvisorSamples               []cadvisorCalibrationPoint `json:"cadvisor_working_set_samples"`
	OTLPSamples                   []otlpCalibrationPoint     `json:"otlp_working_set_samples"`
	CadvisorScrapeErrors          int                        `json:"cadvisor_scrape_errors"`
	CadvisorMissingSamples        int                        `json:"cadvisor_target_series_missing_samples"`
	KubeletScrapeErrors           int                        `json:"kubelet_scrape_errors"`
	KubeletMissingSamples         int                        `json:"kubelet_target_series_missing_samples"`
	CollectorExportFailures       int                        `json:"collector_export_failures"`
	CollectorLogError             string                     `json:"collector_log_error,omitempty"`
	DistinctKubeletSourceTimes    int                        `json:"distinct_kubelet_source_timestamps"`
	DistinctKubeletValues         int                        `json:"distinct_kubelet_working_set_values"`
	DistinctCadvisorSourceTimes   int                        `json:"distinct_cadvisor_source_timestamps"`
	DistinctCadvisorValues        int                        `json:"distinct_cadvisor_working_set_values"`
	DistinctOTLPValues            int                        `json:"distinct_otlp_working_set_values"`
	KubeletSourceFrequencyHz      float64                    `json:"kubelet_source_frequency_hz"`
	CadvisorSourceFrequencyHz     float64                    `json:"cadvisor_source_frequency_hz"`
	EffectiveSourceFrequencyHz    float64                    `json:"effective_source_frequency_hz"`
	OTLPDeliveryFrequencyHz       float64                    `json:"otlp_delivery_frequency_hz"`
	CadvisorSourceFreshness       string                     `json:"cadvisor_source_freshness"`
	ResourceOverhead              calibrationResourceUsage   `json:"resource_overhead"`
	ResourceOverheadError         string                     `json:"resource_overhead_error,omitempty"`
	KernelSamplesOutsideLifetime  int                        `json:"kernel_samples_outside_lifetime"`
	KubeletSamplesOutsideLifetime int                        `json:"kubelet_samples_outside_lifetime"`
	OTLPSamplesOutsideLifetime    int                        `json:"otlp_samples_outside_lifetime"`
	SourceAssessment              string                     `json:"source_assessment"`
	FailureReason                 string                     `json:"failure_reason,omitempty"`
	KernelSamplingError           string                     `json:"kernel_sampling_error,omitempty"`
	KubeletSamplingErrors         []string                   `json:"kubelet_sampling_errors,omitempty"`
	CollectorRestarts             int32                      `json:"collector_restarts_during_measurement"`
}

type samplingFrequencyEvaluation struct {
	Candidates             []samplingCalibration `json:"candidates"`
	SelectedInterval       int                   `json:"selected_interval_ms"`
	SelectedEffectiveMS    int                   `json:"selected_effective_interval_ms"`
	TargetFrequencyHz      float64               `json:"target_effective_observations_per_second"`
	RateTargetReached      bool                  `json:"rate_target_reached"`
	CalibrationPassed      bool                  `json:"calibration_passed"`
	SelectionReason        string                `json:"selection_reason"`
	WorkingSetEstimateNote string                `json:"working_set_estimate_note"`
}

type calibrationResourceUsage struct {
	DurationMS                    int64   `json:"duration_ms"`
	ReferenceIntervalMS           int     `json:"reference_interval_ms,omitempty"`
	MaxAdditionalCPUPercent       float64 `json:"maximum_acceptable_additional_cpu_percent_of_one_core"`
	KubeletCPUPercent             float64 `json:"kubelet_cpu_percent_of_one_core"`
	CollectorCPUPercent           float64 `json:"collector_cpu_percent_of_one_core"`
	ReferenceKubeletCPUPercent    float64 `json:"reference_kubelet_cpu_percent_of_one_core,omitempty"`
	ReferenceCollectorCPUPercent  float64 `json:"reference_collector_cpu_percent_of_one_core,omitempty"`
	AdditionalKubeletCPUPercent   float64 `json:"additional_kubelet_cpu_percent_of_one_core"`
	AdditionalCollectorCPUPercent float64 `json:"additional_collector_cpu_percent_of_one_core"`
	AdditionalCPUPercent          float64 `json:"total_additional_cpu_percent_of_one_core"`
	KubeletRSSBytes               int64   `json:"kubelet_rss_bytes"`
	CollectorRSSBytes             int64   `json:"collector_rss_bytes"`
	ReferenceKubeletRSSBytes      int64   `json:"reference_kubelet_rss_bytes,omitempty"`
	ReferenceCollectorRSSBytes    int64   `json:"reference_collector_rss_bytes,omitempty"`
	AdditionalKubeletRSSBytes     int64   `json:"additional_kubelet_rss_bytes"`
	AdditionalCollectorRSSBytes   int64   `json:"additional_collector_rss_bytes"`
	Acceptable                    bool    `json:"acceptable"`
}

var samplingCandidates = []time.Duration{
	16 * time.Millisecond,
	25 * time.Millisecond,
	50 * time.Millisecond,
	100 * time.Millisecond,
	250 * time.Millisecond,
	500 * time.Millisecond,
	time.Second,
}

// This is an outcome association, not proof that a JVM implements cgroups v2.
// Heap sizing cannot be determined from container memory samples alone.
func classifyEvaluation(support string, diagnostic reportDiagnostic, pod podObservation) string {
	if pod.OOMKilled == nil || pod.ExitCode == nil || pod.TerminationReason == "" {
		return "inconclusive"
	}
	if *pod.OOMKilled {
		if support == "unsupported" && diagnostic.Success && diagnostic.MatchedConfiguration &&
			diagnostic.MaxHeapBytes != nil && diagnostic.ContainerMemoryLimitBytes > 0 &&
			*diagnostic.MaxHeapBytes > diagnostic.ContainerMemoryLimitBytes &&
			diagnostic.MaxHeapOrigin == "ergonomic" && len(diagnostic.ExplicitHeapFlags) == 0 {
			return "risk_consistent"
		}
		return "adverse_outcome"
	}
	if pod.TerminationReason != "Completed" || *pod.ExitCode != 0 {
		return "inconclusive"
	}
	return "risk_not_observed"
}

// The same render bandwidth is used for every JVM. The modality sensitivity
// set is analyzed separately and never changes the rendered distribution.
const (
	frequencyTrailsWidth              = 1920.0
	frequencyTrailsHeight             = 1080.0
	frequencyTrailsLeft               = 60.0
	frequencyTrailsRight              = 360.0
	frequencyTrailsTop                = 20.0
	frequencyTrailsBottom             = 20.0
	frequencyTrailsGridPoints         = 1501
	frequencyTrailsBandwidth          = 2.0
	frequencyTrailsMinimumDomain      = 110.0
	frequencyTrailsDomainStep         = 10.0
	frequencyTrailsCurveCutoff        = 0.005
	frequencyTrailsOverlapFactor      = 3.5
	frequencyTrailsActivePhaseSeconds = 45
)

var frequencyTrailsModalityBandwidths = []float64{2.0, 4.0, 8.0}

type frequencyTrail struct {
	result             fixtureResult
	samples            []float64
	frequencyDensity   []float64
	memoryCostDensity  []float64
	maxMValue          float64
	maxMValueBandwidth float64
	modalityEstimates  []reportModalityEstimate
}

func frequencyTrailsParameters() reportVisualization {
	return reportVisualization{
		Method:                     "Gaussian KDE memory-residency cost trails",
		Metric:                     "container.memory.working_set / effective container memory limit, percent",
		Phase:                      "active_allocation",
		PhaseStartSeconds:          frequencyTrailsActivePhaseSeconds,
		BandwidthPercentagePoints:  frequencyTrailsBandwidth,
		ModalityBandwidths:         append([]float64(nil), frequencyTrailsModalityBandwidths...),
		GridPoints:                 frequencyTrailsGridPoints,
		MinimumDomainMaxPercent:    frequencyTrailsMinimumDomain,
		DomainExtensionStepPercent: frequencyTrailsDomainStep,
		WithinRowDensityScaling:    true,
		CurveSuppressionFraction:   frequencyTrailsCurveCutoff,
		DensityWeighting:           "utilization_percent * KDE_frequency; relative peak per trail",
		Sorting:                    "JDK major descending (16 to 8); fixture name breaks ties",
		OverlapFactor:              frequencyTrailsOverlapFactor,
		OutlierPolicy:              "preserve every measured active-phase value; extend shared domain in fixed steps",
		ShowAxes:                   false,
		ShowGrid:                   true,
		ShowRugMarks:               false,
		RightLabel:                 "jvm.version",
		SampleSource:               "OTLP container.memory.working_set; freshness measured from Kubelet or explicit cAdvisor source timestamps",
		DecorativeColorPolicy:      "warm palette is decorative and encodes no compatibility or OOM result",
		Artifacts:                  []string{"frequency-trails.svg"},
	}
}

func gaussianKDE(samples, grid []float64, bandwidth float64) ([]float64, error) {
	if len(samples) < 2 {
		return nil, fmt.Errorf("Gaussian KDE needs at least 2 samples; got %d", len(samples))
	}
	if !isFinite(bandwidth) || bandwidth <= 0 {
		return nil, fmt.Errorf("Gaussian KDE bandwidth must be positive and finite; got %g", bandwidth)
	}
	for index, sample := range samples {
		if !isFinite(sample) || sample < 0 {
			return nil, fmt.Errorf("sample %d is invalid: %g", index, sample)
		}
	}
	for index, point := range grid {
		if !isFinite(point) {
			return nil, fmt.Errorf("grid point %d is not finite: %g", index, point)
		}
	}

	denominator := float64(len(samples)) * bandwidth * math.Sqrt(2*math.Pi)
	inverseTwoBandwidthSquared := 1 / (2 * bandwidth * bandwidth)
	density := make([]float64, len(grid))
	for gridIndex, point := range grid {
		weight := 0.0
		for _, sample := range samples {
			delta := point - sample
			weight += math.Exp(-delta * delta * inverseTwoBandwidthSquared)
		}
		density[gridIndex] = weight / denominator
	}
	return density, nil
}

func memoryCostDensity(frequency, grid []float64) ([]float64, error) {
	if len(frequency) != len(grid) {
		return nil, fmt.Errorf("frequency/grid lengths differ: %d and %d", len(frequency), len(grid))
	}
	cost := make([]float64, len(grid))
	for index, value := range frequency {
		if !isFinite(grid[index]) || grid[index] < 0 || !isFinite(value) || value < 0 {
			return nil, fmt.Errorf("frequency or grid point %d is invalid", index)
		}
		cost[index] = grid[index] * value
	}
	return cost, nil
}

func maximumMValue(samples, grid, bandwidths []float64) (float64, float64, []reportModalityEstimate, error) {
	if len(bandwidths) == 0 {
		return 0, 0, nil, errors.New("mvalue sensitivity set is empty")
	}
	maximum, selectedBandwidth := 0.0, 0.0
	estimates := make([]reportModalityEstimate, 0, len(bandwidths))
	for _, bandwidth := range bandwidths {
		density, err := gaussianKDE(samples, grid, bandwidth)
		if err != nil {
			return 0, 0, nil, err
		}
		value, err := mvalue(density)
		if err != nil {
			return 0, 0, nil, err
		}
		estimates = append(estimates, reportModalityEstimate{
			BandwidthPercentagePoints: bandwidth,
			MValue:                    value,
		})
		if value > maximum {
			maximum, selectedBandwidth = value, bandwidth
		}
	}
	return maximum, selectedBandwidth, estimates, nil
}

func isFinite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}

func meanAndP99(samples []float64) (float64, float64, error) {
	if len(samples) == 0 {
		return 0, 0, errors.New("cannot summarize an empty sample series")
	}
	values := append([]float64(nil), samples...)
	mean := 0.0
	for index, value := range values {
		if !isFinite(value) || value < 0 {
			return 0, 0, fmt.Errorf("sample %d is invalid: %g", index, value)
		}
		mean += value / float64(len(values))
	}
	sort.Float64s(values)
	p99Index := int(math.Ceil(0.99*float64(len(values)))) - 1
	return mean, values[p99Index], nil
}

// mvalue measures normalized total variation of a density with zero-valued
// boundaries. It is exploratory: peaks with nearly equal height approach 2
// per mode, but it is not a compatibility or OOM classifier.
func mvalue(density []float64) (float64, error) {
	if len(density) == 0 {
		return 0, errors.New("mvalue needs at least one density point")
	}
	peak, variation, previous := 0.0, 0.0, 0.0
	for index, current := range density {
		if !isFinite(current) || current < 0 {
			return 0, fmt.Errorf("density point %d is invalid: %g", index, current)
		}
		variation += math.Abs(current - previous)
		if current > peak {
			peak = current
		}
		previous = current
	}
	variation += math.Abs(previous)
	if peak == 0 {
		return 0, nil
	}
	return variation / peak, nil
}

func prepareFrequencyTrails(results []fixtureResult) ([]frequencyTrail, []float64, float64, error) {
	if len(results) == 0 {
		return nil, nil, 0, errors.New("frequency trails need at least one JVM result")
	}
	trails := make([]frequencyTrail, 0, len(results))
	seenFixtures := make(map[string]bool, len(results))
	maximumPercent := frequencyTrailsMinimumDomain
	for _, result := range results {
		if result.Fixture == "" {
			return nil, nil, 0, errors.New("frequency trail has an empty fixture identity")
		}
		if seenFixtures[result.Fixture] {
			return nil, nil, 0, fmt.Errorf("duplicate frequency trail identity %q", result.Fixture)
		}
		seenFixtures[result.Fixture] = true
		limit := result.Observation.ContainerMemoryLimitBytes
		if limit <= 0 && len(result.Observation.RawMemorySamples) > 0 {
			return nil, nil, 0, fmt.Errorf("%s has invalid effective memory limit %d", result.Fixture, limit)
		}
		if result.Observation.MemorySamples != len(result.Observation.RawMemorySamples) {
			return nil, nil, 0, fmt.Errorf("%s reports %d samples but retains %d raw observations", result.Fixture,
				result.Observation.MemorySamples, len(result.Observation.RawMemorySamples))
		}

		trail := frequencyTrail{result: result, samples: make([]float64, 0, len(result.Observation.RawMemorySamples))}
		phaseStart := int64(0)
		if result.Observation.ContainerStartTimeUnixNano > 0 {
			phaseStart = result.Observation.ContainerStartTimeUnixNano + int64(frequencyTrailsActivePhaseSeconds)*int64(time.Second)
		}
		for index, sample := range result.Observation.RawMemorySamples {
			if sample.TimestampUnixNano <= 0 {
				return nil, nil, 0, fmt.Errorf("%s sample %d has invalid timestamp %d", result.Fixture, index, sample.TimestampUnixNano)
			}
			if sample.WorkingSetBytes < 0 {
				return nil, nil, 0, fmt.Errorf("%s sample %d has negative working set %d", result.Fixture, index, sample.WorkingSetBytes)
			}
			if sample.MemoryUsageBytes < 0 {
				return nil, nil, 0, fmt.Errorf("%s sample %d has negative memory usage %d", result.Fixture, index, sample.MemoryUsageBytes)
			}
			if sample.MemoryLimitBytes <= 0 || sample.MemoryLimitBytes != limit {
				return nil, nil, 0, fmt.Errorf("%s sample %d has invalid memory limit %d; want %d", result.Fixture,
					index, sample.MemoryLimitBytes, limit)
			}
			percent := 100 * float64(sample.WorkingSetBytes) / float64(sample.MemoryLimitBytes)
			if !isFinite(percent) {
				return nil, nil, 0, fmt.Errorf("%s sample %d has non-finite memory percentage", result.Fixture, index)
			}
			if phaseStart > 0 && sample.TimestampUnixNano < phaseStart {
				continue
			}
			trail.samples = append(trail.samples, percent)
			if percent > maximumPercent {
				maximumPercent = percent
			}
		}
		trails = append(trails, trail)
	}

	domainMax := math.Ceil(maximumPercent/frequencyTrailsDomainStep) * frequencyTrailsDomainStep
	if domainMax < frequencyTrailsMinimumDomain {
		domainMax = frequencyTrailsMinimumDomain
	}
	grid := make([]float64, frequencyTrailsGridPoints)
	for index := range grid {
		grid[index] = domainMax * float64(index) / float64(len(grid)-1)
	}
	for index := range trails {
		trail := &trails[index]
		if len(trail.samples) == 0 {
			continue
		}
		mean, _, err := meanAndP99(trail.samples)
		if err != nil {
			return nil, nil, 0, fmt.Errorf("summarize %s: %w", trail.result.Fixture, err)
		}
		maximum := trail.samples[0]
		for _, sample := range trail.samples[1:] {
			if sample > maximum {
				maximum = sample
			}
		}
		distribution := reportDistribution{
			Replicate:                 1,
			Phase:                     "active_allocation",
			SampleCount:               len(trail.samples),
			TargetSampleCount:         targetActiveSamples,
			TargetReached:             len(trail.samples) >= targetActiveSamples,
			MeanUtilizationPercent:    mean,
			MaximumUtilizationPercent: maximum,
		}
		if len(trail.samples) >= 2 {
			trail.frequencyDensity, err = gaussianKDE(trail.samples, grid, frequencyTrailsBandwidth)
			if err != nil {
				return nil, nil, 0, fmt.Errorf("estimate frequency for %s: %w", trail.result.Fixture, err)
			}
			trail.memoryCostDensity, err = memoryCostDensity(trail.frequencyDensity, grid)
			if err != nil {
				return nil, nil, 0, fmt.Errorf("estimate memory cost for %s: %w", trail.result.Fixture, err)
			}
			trail.maxMValue, trail.maxMValueBandwidth, distribution.MValueByBandwidth, err =
				maximumMValue(trail.samples, grid, frequencyTrailsModalityBandwidths)
			if err != nil {
				return nil, nil, 0, fmt.Errorf("estimate modality for %s: %w", trail.result.Fixture, err)
			}
			trail.modalityEstimates = append([]reportModalityEstimate(nil), distribution.MValueByBandwidth...)
			distribution.MValue = floatPointer(trail.maxMValue)
			distribution.MValueBandwidthPercent = trail.maxMValueBandwidth
		}
		trail.result.Distribution = &distribution
	}
	sort.SliceStable(trails, func(i, j int) bool {
		leftMajor := majorFromVersion(trails[i].result.JVM.Version)
		rightMajor := majorFromVersion(trails[j].result.JVM.Version)
		if leftMajor == rightMajor {
			return trails[i].result.Fixture < trails[j].result.Fixture
		}
		return leftMajor > rightMajor
	})
	return trails, grid, domainMax, nil
}

func frequencyResultsWithAnalysis(results []fixtureResult) ([]fixtureResult, error) {
	if len(results) == 0 {
		return []fixtureResult{}, nil
	}
	trails, _, _, err := prepareFrequencyTrails(results)
	if err != nil {
		return nil, err
	}
	analyzed := append([]fixtureResult(nil), results...)
	resultIndex := make(map[string]int, len(analyzed))
	for index, result := range analyzed {
		resultIndex[result.Fixture] = index
	}
	for _, trail := range trails {
		if index, ok := resultIndex[trail.result.Fixture]; ok {
			analyzed[index].Distribution = trail.result.Distribution
		}
	}
	return analyzed, nil
}

func executionStatus(observation reportObservation) string {
	if observation.OOMKilled != nil && *observation.OOMKilled &&
		observation.TerminationReason != nil && *observation.TerminationReason == "OOMKilled" {
		return "OOMKilled"
	}
	return ""
}

func frequencyTrailsX(percent, domainMax float64) float64 {
	plotWidth := frequencyTrailsWidth - frequencyTrailsLeft - frequencyTrailsRight
	return frequencyTrailsLeft + plotWidth*percent/domainMax
}

func renderFrequencyTrails(results []fixtureResult) ([]byte, error) {
	trails, grid, domainMax, err := prepareFrequencyTrails(results)
	if err != nil {
		return nil, err
	}

	var output bytes.Buffer
	chart := svg.New(&output)
	chart.Decimals = 3
	chart.Startview(frequencyTrailsWidth, frequencyTrailsHeight, 0, 0, frequencyTrailsWidth, frequencyTrailsHeight)
	chart.Rect(0, 0, frequencyTrailsWidth, frequencyTrailsHeight, "fill:#fff;stroke:none")
	rowStep := (frequencyTrailsHeight - frequencyTrailsTop - frequencyTrailsBottom) /
		(float64(len(trails)-1) + frequencyTrailsOverlapFactor)
	ridgeHeight := rowStep * frequencyTrailsOverlapFactor
	firstBaseline := frequencyTrailsTop + ridgeHeight
	for index, trail := range trails {
		baseline := firstBaseline + float64(index)*rowStep
		chart.Line(frequencyTrailsLeft, baseline, frequencyTrailsWidth-frequencyTrailsRight, baseline,
			"class=\"trail-baseline\"", "data-fixture=\""+trail.result.Fixture+"\"",
			"data-domain-max-percent=\""+strconv.FormatFloat(domainMax, 'f', 3, 64)+"\"",
			"stroke:#222;stroke-width:0.65")
		if len(trail.memoryCostDensity) > 0 {
			drawMemoryCostTrail(chart, trail, grid, domainMax, baseline, ridgeHeight, index)
		}
		if version := trail.result.JVM.Version; version != "" {
			chart.Text(frequencyTrailsWidth-frequencyTrailsRight+16, baseline+7, version,
				"class=\"jdk-version-label\"", "data-fixture=\""+trail.result.Fixture+"\"",
				"text-anchor:start;font-family:sans-serif;font-size:20px;fill:#111")
		}
	}
	chart.End()
	return output.Bytes(), nil
}

var memoryCostPalette = [...]string{
	"#EE3600", "#FF9900", "#FFC900", "#F36B00", "#E92700",
	"#FFB300", "#F47D00", "#FFDA00", "#F14A00",
}

func drawMemoryCostTrail(
	chart *svg.SVG,
	trail frequencyTrail,
	grid []float64,
	domainMax, baseline, height float64,
	order int,
) {
	peak := 0.0
	for _, value := range trail.memoryCostDensity {
		if value > peak {
			peak = value
		}
	}
	if peak <= 0 {
		return
	}
	fill := memoryCostPalette[order%len(memoryCostPalette)]
	const fillOpacity = "0.94"
	const strokeWidth = "0.8"
	cutoff := peak * frequencyTrailsCurveCutoff
	segment := make([]int, 0, len(trail.memoryCostDensity))
	drawSegment := func() {
		if len(segment) < 2 {
			segment = segment[:0]
			return
		}
		var path strings.Builder
		first, last := segment[0], segment[len(segment)-1]
		fmt.Fprintf(&path, "M %.3f %.3f", frequencyTrailsX(grid[first], domainMax), baseline)
		for _, point := range segment {
			x := frequencyTrailsX(grid[point], domainMax)
			y := baseline - height*trail.memoryCostDensity[point]/peak
			fmt.Fprintf(&path, " L %.3f %.3f", x, y)
		}
		fmt.Fprintf(&path, " L %.3f %.3f Z", frequencyTrailsX(grid[last], domainMax), baseline)
		chart.Path(path.String(), "class=\"memory-cost-trail\"",
			"data-fixture=\""+trail.result.Fixture+"\"",
			"data-sample-count=\""+strconv.Itoa(len(trail.samples))+"\"",
			"data-mvalue=\""+strconv.FormatFloat(trail.maxMValue, 'f', 6, 64)+"\"",
			"data-domain-max-percent=\""+strconv.FormatFloat(domainMax, 'f', 3, 64)+"\"",
			"fill:"+fill+";fill-opacity:"+fillOpacity+";stroke:#111;stroke-width:"+strokeWidth+";stroke-linejoin:round;stroke-linecap:round")
		segment = segment[:0]
	}
	for point, value := range trail.memoryCostDensity {
		if value < cutoff {
			drawSegment()
			continue
		}
		segment = append(segment, point)
	}
	drawSegment()
}
func TestClassifyEvaluation(t *testing.T) {
	completed := podObservation{OOMKilled: boolPointer(false), ExitCode: int32Pointer(0), TerminationReason: "Completed"}
	oom := podObservation{OOMKilled: boolPointer(true), ExitCode: int32Pointer(137), TerminationReason: "OOMKilled"}
	unsafeHeap := reportDiagnostic{
		Success: true, MatchedConfiguration: true, MaxHeapBytes: int64Pointer(512 << 20),
		ContainerMemoryLimitBytes: memoryLimit, MaxHeapOrigin: "ergonomic",
	}
	cases := []struct {
		support    string
		diagnostic reportDiagnostic
		pod        podObservation
		want       string
	}{
		{"unsupported", unsafeHeap, oom, "risk_consistent"},
		{"unsupported", reportDiagnostic{}, oom, "adverse_outcome"},
		{"supported", reportDiagnostic{}, completed, "risk_not_observed"},
		{"unsupported", reportDiagnostic{}, completed, "risk_not_observed"},
		{"supported", reportDiagnostic{}, oom, "adverse_outcome"},
		{"unsupported", unsafeHeap, podObservation{}, "inconclusive"},
	}
	for _, tc := range cases {
		if got := classifyEvaluation(tc.support, tc.diagnostic, tc.pod); got != tc.want {
			t.Errorf("classifyEvaluation(%q, %+v, %+v) = %q; want %q", tc.support, tc.diagnostic, tc.pod, got, tc.want)
		}
	}
}

func int32Pointer(value int32) *int32 { return &value }

func int64Pointer(value int64) *int64 { return &value }

func floatPointer(value float64) *float64 { return &value }

func TestGaussianKDESingleMode(t *testing.T) {
	samples := []float64{49.8, 49.9, 49.95, 50, 50.05, 50.1, 50.2}
	grid := uniformGrid(0, 100, 1001)
	density, err := gaussianKDE(samples, grid, frequencyTrailsBandwidth)
	if err != nil {
		t.Fatal(err)
	}
	peakIndex := maximumIndex(density)
	if got := grid[peakIndex]; math.Abs(got-50) > 0.2 {
		t.Fatalf("single-mode peak = %.2f, want near 50", got)
	}
	if area := integrate(density, grid[1]-grid[0]); math.Abs(area-1) > 0.001 {
		t.Fatalf("KDE area = %.6f, want approximately 1", area)
	}
}

func TestGaussianKDESeparatedModes(t *testing.T) {
	samples := []float64{29.8, 29.9, 30, 30.1, 30.2, 69.8, 69.9, 70, 70.1, 70.2}
	grid := uniformGrid(0, 100, 1001)
	density, err := gaussianKDE(samples, grid, frequencyTrailsBandwidth)
	if err != nil {
		t.Fatal(err)
	}
	if got := localPeakCount(density); got != 2 {
		t.Fatalf("separated modes produced %d local peaks, want 2", got)
	}
}

func TestGaussianKDEDeterministic(t *testing.T) {
	samples := []float64{7.5, 8, 8.25, 21, 35.5}
	grid := uniformGrid(0, 100, 1501)
	first, err := gaussianKDE(samples, grid, frequencyTrailsBandwidth)
	if err != nil {
		t.Fatal(err)
	}
	second, err := gaussianKDE(samples, grid, frequencyTrailsBandwidth)
	if err != nil {
		t.Fatal(err)
	}
	for index := range first {
		if math.Float64bits(first[index]) != math.Float64bits(second[index]) {
			t.Fatalf("KDE differs at grid point %d: %.17g != %.17g", index, first[index], second[index])
		}
	}
}

func TestFrequencyTrailStatisticsAndLongTail(t *testing.T) {
	samples := make([]float64, 100, 105)
	for index := range samples {
		samples[index] = 10
	}
	samples = append(samples, 20, 30, 50, 80, 120)
	mean, p99, err := meanAndP99(samples)
	if err != nil {
		t.Fatal(err)
	}
	if math.Abs(mean-12.380952381) > 1e-9 {
		t.Fatalf("mean = %.10f, want 12.380952381", mean)
	}
	if p99 != 80 {
		t.Fatalf("nearest-rank p99 = %g, want 80", p99)
	}
	grid := uniformGrid(0, 130, 1301)
	density, err := gaussianKDE(samples, grid, frequencyTrailsBandwidth)
	if err != nil {
		t.Fatal(err)
	}
	if density[gridIndex(grid, 120)] <= 0 {
		t.Fatal("KDE omitted the observed long-tail sample")
	}
}

func TestGaussianKDERepeatedAndInsufficientSamples(t *testing.T) {
	grid := uniformGrid(0, 50, 501)
	density, err := gaussianKDE([]float64{25, 25, 25, 25}, grid, frequencyTrailsBandwidth)
	if err != nil {
		t.Fatal(err)
	}
	if grid[maximumIndex(density)] != 25 {
		t.Fatalf("identical observations peak at %g, want 25", grid[maximumIndex(density)])
	}
	if _, err := gaussianKDE([]float64{25}, grid, frequencyTrailsBandwidth); err == nil {
		t.Fatal("one sample produced a KDE; want an explicit insufficient-sample error")
	}
	if _, _, err := meanAndP99(nil); err == nil {
		t.Fatal("empty observations produced summary statistics")
	}
	if _, _, err := meanAndP99([]float64{25}); err != nil {
		t.Fatalf("one real sample should still have descriptive statistics: %v", err)
	}
}

func TestFrequencyTrailsRejectInvalidMeasurements(t *testing.T) {
	tests := []struct {
		name   string
		result fixtureResult
	}{
		{name: "negative working set", result: testFrequencyResult("java-9", []float64{-1}, "Unknown")},
		{name: "zero limit with samples", result: fixtureResult{Fixture: "java-9", Observation: reportObservation{
			MemorySamples:    1,
			RawMemorySamples: []reportMemorySample{{TimestampUnixNano: 1, WorkingSetBytes: 10, MemoryLimitBytes: 0}},
		}}},
		{name: "negative memory usage", result: fixtureResult{Fixture: "java-9", Observation: reportObservation{
			ContainerMemoryLimitBytes: 1_000, MemorySamples: 1,
			RawMemorySamples: []reportMemorySample{{TimestampUnixNano: 1, WorkingSetBytes: 10, MemoryUsageBytes: -1, MemoryLimitBytes: 1_000}},
		}}},
		{name: "inconsistent sample limit", result: fixtureResult{Fixture: "java-9", Observation: reportObservation{
			ContainerMemoryLimitBytes: 1_000, MemorySamples: 1,
			RawMemorySamples: []reportMemorySample{{TimestampUnixNano: 1, WorkingSetBytes: 10, MemoryLimitBytes: 2_000}},
		}}},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			if _, err := renderFrequencyTrails([]fixtureResult{testCase.result}); err == nil {
				t.Fatal("renderFrequencyTrails() accepted invalid measurements")
			}
		})
	}
	for _, invalid := range [][]float64{{math.NaN(), 1}, {math.Inf(1), 1}, {-1, 1}} {
		if _, err := gaussianKDE(invalid, []float64{0, 1}, frequencyTrailsBandwidth); err == nil {
			t.Errorf("gaussianKDE() accepted invalid samples %v", invalid)
		}
	}
	if _, err := gaussianKDE([]float64{1, 2}, []float64{0, math.Inf(1)}, frequencyTrailsBandwidth); err == nil {
		t.Fatal("gaussianKDE() accepted an infinite grid point")
	}
	if _, err := gaussianKDE([]float64{1, 2}, []float64{0, 1}, 0); err == nil {
		t.Fatal("gaussianKDE() accepted a zero bandwidth")
	}
}

func TestFrequencyTrailsAllowsMissingObservationsInPartialReport(t *testing.T) {
	result := fixtureResult{Fixture: "java-9", Observation: reportObservation{}}
	encoded, err := renderFrequencyTrails([]fixtureResult{result})
	if err != nil {
		t.Fatalf("render partial report without memory observations: %v", err)
	}
	if err := validateSVG(encoded); err != nil {
		t.Fatalf("partial SVG is invalid: %v", err)
	}
}

func TestFrequencyTrailsInsufficientSamplesRemainUnembellished(t *testing.T) {
	for _, testCase := range []struct {
		name        string
		percentages []float64
	}{
		{name: "one sample", percentages: []float64{42}},
		{name: "no samples", percentages: nil},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			encoded, err := renderFrequencyTrails([]fixtureResult{testFrequencyResult("java-9", testCase.percentages, "Unknown")})
			if err != nil {
				t.Fatal(err)
			}
			for _, forbidden := range []string{"KDE unavailable", "mean/p99", "n=0", "Unknown", "Completed", "Running"} {
				if strings.Contains(string(encoded), forbidden) {
					t.Errorf("SVG contains forbidden explanatory/status text %q", forbidden)
				}
			}
			if err := validateSVG(encoded); err != nil {
				t.Fatalf("SVG is invalid: %v", err)
			}
		})
	}
}

func triangularReferenceSamples(center, halfWidth float64, count int) []float64 {
	samples := make([]float64, count)
	for index := range samples {
		probability := (float64(index) + 0.5) / float64(count)
		if probability < 0.5 {
			samples[index] = center - halfWidth + halfWidth*math.Sqrt(2*probability)
		} else {
			samples[index] = center + halfWidth - halfWidth*math.Sqrt(2*(1-probability))
		}
	}
	return samples
}

func exponentialReferenceSamples(base, scale float64, count int) []float64 {
	samples := make([]float64, count)
	for index := range samples {
		probability := (float64(index) + 0.5) / float64(count)
		samples[index] = base - scale*math.Log1p(-probability)
	}
	return samples
}

// gaussianReferenceSamples creates deterministic normal data for the SVG reference test only.
func gaussianReferenceSamples(center, standardDeviation float64, count int) []float64 {
	samples := make([]float64, count)
	for index := range samples {
		probability := (float64(index) + 0.5) / float64(count)
		samples[index] = math.Max(0, center+standardDeviation*normalQuantile(probability))
	}
	return samples
}

func normalQuantile(probability float64) float64 {
	low, high := -8.0, 8.0
	for iteration := 0; iteration < 64; iteration++ {
		middle := (low + high) / 2
		cumulative := (1 + math.Erf(middle/math.Sqrt2)) / 2
		if cumulative < probability {
			low = middle
		} else {
			high = middle
		}
	}
	return (low + high) / 2
}

func frequencyTrailsReferenceResults() []fixtureResult {
	java8 := append(triangularReferenceSamples(5.5, 2, 80), exponentialReferenceSamples(7, 8, 35)...)
	java8 = append(java8, 72, 96)
	java9 := append(triangularReferenceSamples(5.5, 2, 80), exponentialReferenceSamples(7, 8, 35)...)
	java9 = append(java9, 72, 96)
	java10 := append(triangularReferenceSamples(5.5, 2, 75), exponentialReferenceSamples(7, 9, 40)...)
	java10 = append(java10, 68, 79)
	java11 := gaussianReferenceSamples(38, 13, 120)
	java12 := append(triangularReferenceSamples(5.5, 2, 90), exponentialReferenceSamples(8, 8, 22)...)
	java12 = append(java12, 48, 56, 67)
	java13 := append(triangularReferenceSamples(5.5, 2, 25), gaussianReferenceSamples(40, 14, 75)...)
	java13 = append(java13, 70, 78)
	java14 := append(triangularReferenceSamples(5.5, 2, 25), gaussianReferenceSamples(20, 5, 65)...)
	java14 = append(java14, exponentialReferenceSamples(23, 12, 30)...)
	java14 = append(java14, 80)
	java15 := append(triangularReferenceSamples(5.5, 2, 105), exponentialReferenceSamples(7, 5, 20)...)
	java16 := append(triangularReferenceSamples(5.5, 2, 100), exponentialReferenceSamples(7, 7, 20)...)
	java16 = append(java16, 45, 65)

	distributions := [][]float64{java8, java9, java10, java11, java12, java13, java14, java15, java16}
	versions := []string{
		"1.8.0_292-b10", "9.0.4+11", "10.0.2-adoptopenjdk+13", "11.0.11+9",
		"12.0.2+10", "13.0.2+8", "14.0.2+12", "15.0.2+7", "16.0.1+9",
	}
	results := make([]fixtureResult, len(distributions))
	for index, samples := range distributions {
		sort.Float64s(samples)
		status := "OOMKilled"
		if index >= 7 {
			status = "Completed"
		}
		results[index] = testFrequencyResult(fixtureName(index+8), samples, status)
		results[index].JVM.Version = versions[index]
	}
	return results
}

func TestExecutionStatusRequiresConfirmedOOMReason(t *testing.T) {
	oomReason := "OOMKilled"
	completed := "Completed"
	for _, testCase := range []struct {
		name        string
		observation reportObservation
		want        string
	}{
		{name: "confirmed OOM", observation: reportObservation{OOMKilled: boolPointer(true), TerminationReason: &oomReason}, want: "OOMKilled"},
		{name: "missing reason", observation: reportObservation{OOMKilled: boolPointer(true)}, want: ""},
		{name: "conflicting evidence", observation: reportObservation{OOMKilled: boolPointer(false), TerminationReason: &oomReason}, want: ""},
		{name: "completed", observation: reportObservation{TerminationReason: &completed, ExitCode: int32Pointer(0), PodPhase: string(corev1.PodSucceeded)}, want: ""},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			if got := executionStatus(testCase.observation); got != testCase.want {
				t.Errorf("executionStatus() = %q, want %q", got, testCase.want)
			}
		})
	}
}

func TestFrequencyTrailsReportRetainsRawSamples(t *testing.T) {
	result := testFrequencyResult("java-9", []float64{50, 101}, "OOMKilled")
	result.Observation.TerminationTimeUnixNano = int64(3 * time.Second)
	encoded, err := json.Marshal(experimentReport{Results: []fixtureResult{result}})
	if err != nil {
		t.Fatal(err)
	}
	var decoded experimentReport
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	got := decoded.Results[0].Observation.RawMemorySamples
	if len(got) != 2 || got[1].TimestampUnixNano != int64(2*time.Second) || got[1].WorkingSetBytes != 101_000 ||
		got[1].MemoryUsageBytes != 101_000 || got[1].MemoryLimitBytes != 100_000 {
		t.Fatalf("raw report samples = %+v, want original timestamps, bytes, and limit", got)
	}
	observation := decoded.Results[0].Observation
	if observation.TerminationTimeUnixNano != int64(3*time.Second) {
		t.Fatalf("termination time was not retained: %+v", observation)
	}
}

func TestWriteCompactResults(t *testing.T) {
	t.Chdir(t.TempDir())
	const start = int64(time.Second)
	heap := int64(2604662784)
	report := experimentReport{
		Run: reportRun{
			ID: "new-run", SourceDigest: strings.Repeat("a", 64), CollectorConfigDigest: strings.Repeat("b", 64),
		},
		Results: []fixtureResult{
			{
				JVM:        reportJVM{Version: "1.8.0_292-b10"},
				Prediction: reportPrediction{Support: "unsupported"},
				Diagnostic: reportDiagnostic{Success: true, MatchedConfiguration: true, MaxHeapBytes: &heap},
				Observation: reportObservation{
					OOMKilled: boolPointer(true), ContainerStartTimeUnixNano: start,
					RawMemorySamples: []reportMemorySample{
						{TimestampUnixNano: start + 887987654, WorkingSetBytes: 10321920},
						{TimestampUnixNano: start + 887999999, WorkingSetBytes: 10321920},
						{TimestampUnixNano: start + 919000000, WorkingSetBytes: 9007199254740993},
					},
				},
			},
			{
				JVM:        reportJVM{Version: "16.0.1+9"},
				Prediction: reportPrediction{Support: "supported"},
				Diagnostic: reportDiagnostic{Success: true, MaxHeapBytes: &heap},
				Observation: reportObservation{
					OOMKilled: boolPointer(false),
				},
			},
			{
				Prediction:  reportPrediction{Support: "unknown"},
				Diagnostic:  reportDiagnostic{MatchedConfiguration: true, MaxHeapBytes: &heap},
				Observation: reportObservation{ExitCode: int32Pointer(137)},
			},
			{},
		},
	}
	const want = "[{\"version\":\"1.8.0_292-b10\",\"supported\":false,\"heap_bytes\":2604662784,\"oom\":true,\"samples\":[[887,10321920],[887,10321920],[919,9007199254740993]]}," +
		"{\"version\":\"16.0.1+9\",\"supported\":true,\"heap_bytes\":null,\"oom\":false,\"samples\":[]}," +
		"{\"version\":\"\",\"supported\":null,\"heap_bytes\":null,\"oom\":null,\"samples\":[]}," +
		"{\"version\":\"\",\"supported\":null,\"heap_bytes\":null,\"oom\":null,\"samples\":[]}]\n"
	var indented bytes.Buffer
	if err := json.Indent(&indented, []byte(want), "", "  "); err != nil {
		t.Fatal(err)
	}
	check := func(path string) {
		t.Helper()
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, indented.Bytes()) {
			t.Errorf("%s = %s, want %s", path, got, indented.Bytes())
		}
	}
	if err := writeResults(report); err != nil {
		t.Fatal(err)
	}
	check("results.json")
	if err := writeResults(report); err == nil {
		t.Fatal("writeResults accepted an existing report")
	}
	check("results.json")
	if err := os.Rename("results.json", "results.json.previous"); err != nil {
		t.Fatal(err)
	}
	if err := writeResults(report); err != nil {
		t.Fatal(err)
	}
	check("results.json")
	check("results.json.previous")
	files, err := filepath.Glob(".results.json-*")
	if err != nil || len(files) != 0 {
		t.Fatalf("temporary result files = %v, err = %v", files, err)
	}
	if sample := report.Results[0].Observation.RawMemorySamples[0]; sample.TimestampUnixNano != start+887987654 || sample.WorkingSetBytes != 10321920 {
		t.Errorf("writeResults modified an original sample: %+v", sample)
	}
}

func TestCompactResultsRejectsInvalidEvidence(t *testing.T) {
	for _, fixture := range []fixtureResult{
		{Prediction: reportPrediction{Support: "invalid"}},
		{Observation: reportObservation{RawMemorySamples: []reportMemorySample{{TimestampUnixNano: 1}}}},
		{Observation: reportObservation{ContainerStartTimeUnixNano: 2, RawMemorySamples: []reportMemorySample{{TimestampUnixNano: 1}}}},
		{Observation: reportObservation{ContainerStartTimeUnixNano: 1, RawMemorySamples: []reportMemorySample{{TimestampUnixNano: 1, WorkingSetBytes: -1}}}},
	} {
		if _, err := compactResults(experimentReport{Results: []fixtureResult{fixture}}); err == nil {
			t.Errorf("compactResults accepted invalid evidence: %+v", fixture)
		}
	}
}

func uniformGrid(start, end float64, count int) []float64 {
	grid := make([]float64, count)
	for index := range grid {
		grid[index] = start + (end-start)*float64(index)/float64(count-1)
	}
	return grid
}

func integrate(density []float64, step float64) float64 {
	area := 0.0
	for _, value := range density {
		area += value * step
	}
	return area
}

func maximumIndex(values []float64) int {
	maximum := 0
	for index := 1; index < len(values); index++ {
		if values[index] > values[maximum] {
			maximum = index
		}
	}
	return maximum
}

func localPeakCount(values []float64) int {
	peaks := 0
	for index := 1; index < len(values)-1; index++ {
		if values[index] > values[index-1] && values[index] > values[index+1] {
			peaks++
		}
	}
	return peaks
}

func gridIndex(grid []float64, value float64) int {
	return int(math.Round(value / (grid[len(grid)-1] / float64(len(grid)-1))))
}

func testFrequencyResult(fixture string, percentages []float64, status string) fixtureResult {
	limit := int64(100_000)
	observation := reportObservation{
		ContainerMemoryLimitBytes: limit,
		MemorySamples:             len(percentages),
		RawMemorySamples:          make([]reportMemorySample, 0, len(percentages)),
	}
	switch status {
	case "OOMKilled":
		observation.OOMKilled = boolPointer(true)
		reason := "OOMKilled"
		observation.TerminationReason = &reason
		observation.PodPhase = string(corev1.PodFailed)
		exit := int32(137)
		observation.ExitCode = &exit
	case "Completed":
		reason := "Completed"
		observation.TerminationReason = &reason
		observation.PodPhase = string(corev1.PodSucceeded)
		exit := int32(0)
		observation.ExitCode = &exit
	case "Running":
		observation.PodPhase = string(corev1.PodRunning)
	}
	for index, percent := range percentages {
		observation.RawMemorySamples = append(observation.RawMemorySamples, reportMemorySample{
			TimestampUnixNano: int64(index+1) * int64(time.Second),
			WorkingSetBytes:   int64(math.Round(percent * float64(limit) / 100)),
			MemoryUsageBytes:  int64(math.Round(percent * float64(limit) / 100)),
			MemoryLimitBytes:  limit,
		})
	}
	return fixtureResult{Fixture: fixture, Observation: observation}
}

func assertPolylineBounds(points string, left, right float64) error {
	for _, pair := range strings.Fields(points) {
		coordinates := strings.Split(pair, ",")
		if len(coordinates) != 2 {
			return fmt.Errorf("invalid KDE polyline point %q", pair)
		}
		x, err := strconv.ParseFloat(coordinates[0], 64)
		if err != nil {
			return err
		}
		if x < left-0.001 || x > right+0.001 {
			return fmt.Errorf("KDE point x=%.3f lies outside plot domain %.3f..%.3f", x, left, right)
		}
	}
	return nil
}

func isGrayscaleHex(color string) bool {
	if !strings.HasPrefix(color, "#") {
		return false
	}
	value := strings.TrimPrefix(color, "#")
	if len(value) == 3 {
		return value[0] == value[1] && value[1] == value[2]
	}
	if len(value) == 6 || len(value) == 8 {
		return value[0:2] == value[2:4] && value[2:4] == value[4:6]
	}
	return false
}

func validateSVG(encoded []byte) error {
	decoder := xml.NewDecoder(bytes.NewReader(encoded))
	depth := 0
	rootCount := 0
	for {
		token, err := decoder.Token()
		if err == io.EOF {
			if rootCount != 1 || depth != 0 {
				return fmt.Errorf("SVG has %d root elements and final depth %d", rootCount, depth)
			}
			return nil
		}
		if err != nil {
			return err
		}
		switch element := token.(type) {
		case xml.StartElement:
			if depth == 0 {
				rootCount++
			}
			depth++
			seen := make(map[xml.Name]bool, len(element.Attr))
			for _, attribute := range element.Attr {
				if seen[attribute.Name] {
					return fmt.Errorf("element %s has duplicate attribute %s", element.Name.Local, attribute.Name.Local)
				}
				seen[attribute.Name] = true
			}
		case xml.EndElement:
			depth--
		}
	}
}

func boolPointer(value bool) *bool { return &value }

func fixtureName(major int) string { return fmt.Sprintf("java-%d", major) }

func fixtureForPod(name string) int {
	for _, fixture := range javaFixtures {
		if name == fixtureName(fixture.Major) {
			return fixture.Major
		}
	}
	return 0
}

func logBody(value *commonpb.AnyValue) string {
	if value == nil {
		return ""
	}
	if body, ok := value.GetValue().(*commonpb.AnyValue_StringValue); ok {
		return body.StringValue
	}
	if body, ok := value.GetValue().(*commonpb.AnyValue_BytesValue); ok {
		return string(body.BytesValue)
	}
	encoded, err := json.Marshal(anyValueInterface(value))
	if err != nil {
		return ""
	}
	return string(encoded)
}

func anyValueInterface(value *commonpb.AnyValue) any {
	if value == nil {
		return nil
	}
	switch item := value.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return item.StringValue
	case *commonpb.AnyValue_IntValue:
		return item.IntValue
	case *commonpb.AnyValue_DoubleValue:
		return item.DoubleValue
	case *commonpb.AnyValue_BoolValue:
		return item.BoolValue
	case *commonpb.AnyValue_ArrayValue:
		values := make([]any, 0, len(item.ArrayValue.GetValues()))
		for _, nested := range item.ArrayValue.GetValues() {
			values = append(values, anyValueInterface(nested))
		}
		return values
	case *commonpb.AnyValue_KvlistValue:
		values := make(map[string]any)
		for _, entry := range item.KvlistValue.GetValues() {
			if entry != nil {
				values[entry.GetKey()] = anyValueInterface(entry.GetValue())
			}
		}
		return values
	case *commonpb.AnyValue_BytesValue:
		return string(item.BytesValue)
	default:
		return nil
	}
}

func mergedAttributes(resource *resourcepb.Resource, record *logspb.LogRecord) map[string]*commonpb.AnyValue {
	attributes := resourceAttributes(resource)
	for key, value := range recordAttributes(record) {
		attributes[key] = value
	}
	return attributes
}

func podNameFromAttributes(attributes map[string]*commonpb.AnyValue) string {
	for _, key := range []string{"k8s.pod.name", "pod", "pod.name"} {
		if name := stringValue(attributes[key]); name != "" {
			return name
		}
	}
	return ""
}

type podJSON struct {
	Kind     string `json:"kind"`
	Metadata struct {
		Name string `json:"name"`
		UID  string `json:"uid"`
	} `json:"metadata"`
	InvolvedObject struct {
		Name string `json:"name"`
		UID  string `json:"uid"`
	} `json:"involvedObject"`
	Regarding struct {
		Name string `json:"name"`
		UID  string `json:"uid"`
	} `json:"regarding"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
	Status  struct {
		Phase             string `json:"phase"`
		StartTime         string `json:"startTime"`
		ContainerStatuses []struct {
			RestartCount int32 `json:"restartCount"`
			State        struct {
				Running *struct {
					StartedAt string `json:"startedAt"`
				} `json:"running"`
				Terminated *struct {
					Reason     string `json:"reason"`
					ExitCode   int32  `json:"exitCode"`
					StartedAt  string `json:"startedAt"`
					FinishedAt string `json:"finishedAt"`
				} `json:"terminated"`
			} `json:"state"`
			LastState struct {
				Terminated *struct {
					Reason     string `json:"reason"`
					ExitCode   int32  `json:"exitCode"`
					StartedAt  string `json:"startedAt"`
					FinishedAt string `json:"finishedAt"`
				} `json:"terminated"`
			} `json:"lastState"`
		} `json:"containerStatuses"`
	} `json:"status"`
}

func decodePodObject(body string) (string, podObservation, bool) {
	var envelope struct {
		Object json.RawMessage `json:"object"`
	}
	payload := []byte(body)
	if err := json.Unmarshal(payload, &envelope); err == nil && len(envelope.Object) > 0 {
		var encoded string
		if err := json.Unmarshal(envelope.Object, &encoded); err == nil {
			payload = []byte(encoded)
		} else {
			payload = envelope.Object
		}
	}

	var object podJSON
	if err := json.Unmarshal(payload, &object); err != nil || object.Kind == "" {
		return "", podObservation{}, false
	}
	name := object.Metadata.Name
	if object.Kind == "Event" {
		name = object.InvolvedObject.Name
		if name == "" {
			name = object.Regarding.Name
		}
	} else if name == "" {
		name = object.InvolvedObject.Name
	}
	if fixtureForPod(name) == 0 {
		return "", podObservation{}, false
	}
	observation := podObservation{UID: object.Metadata.UID, Phase: object.Status.Phase}
	if started, err := time.Parse(time.RFC3339Nano, object.Status.StartTime); err == nil {
		observation.ContainerStartNS = started.UnixNano()
	}
	if object.Kind == "Event" {
		observation.UID = object.InvolvedObject.UID
		if observation.UID == "" {
			observation.UID = object.Regarding.UID
		}
		if strings.Contains(strings.ToLower(object.Reason+" "+object.Message), "oomkilling") {
			observation.OOMKilled = boolPointer(true)
		}
		return name, observation, true
	}
	for _, container := range object.Status.ContainerStatuses {
		observation.RestartCount += container.RestartCount
		startedAt := ""
		if container.State.Running != nil {
			startedAt = container.State.Running.StartedAt
		}
		terminated := container.State.Terminated
		if terminated == nil {
			terminated = container.LastState.Terminated
		}
		if terminated == nil {
			if started, err := time.Parse(time.RFC3339Nano, startedAt); err == nil {
				observation.ContainerStartNS = started.UnixNano()
			}
			continue
		}
		if started, err := time.Parse(time.RFC3339Nano, terminated.StartedAt); err == nil {
			observation.ContainerStartNS = started.UnixNano()
		}
		observation.TerminationReason = terminated.Reason
		if finished, err := time.Parse(time.RFC3339Nano, terminated.FinishedAt); err == nil {
			observation.TerminationUnixNS = finished.UnixNano()
		}
		exitCode := terminated.ExitCode
		observation.ExitCode = &exitCode
		oomKilled := terminated.Reason == "OOMKilled"
		observation.OOMKilled = &oomKilled
	}
	return name, observation, true
}

func numberDataPoint(point *metricspb.NumberDataPoint) (int64, bool) {
	if point == nil {
		return 0, false
	}
	switch value := point.GetValue().(type) {
	case *metricspb.NumberDataPoint_AsInt:
		return value.AsInt, value.AsInt >= 0
	case *metricspb.NumberDataPoint_AsDouble:
		if !isFinite(value.AsDouble) || value.AsDouble < 0 || value.AsDouble > float64(math.MaxInt64) {
			return 0, false
		}
		return int64(value.AsDouble), true
	default:
		return 0, false
	}
}

type metricSeries struct {
	Sample   memorySample
	hasUsage bool
	hasWork  bool
}

type metricSeriesKey struct {
	fixture     string
	podUID      string
	container   string
	containerID string
	timestamp   int64
}

type metricValueKey struct {
	metric string
	series metricSeriesKey
}

// samplesThroughTermination treats the Kubernetes termination timestamp as
// the end of the container lifetime. Later telemetry cannot extend it.
func samplesThroughTermination(samples []memorySample, terminationUnixNS int64) []memorySample {
	if terminationUnixNS <= 0 {
		return samples
	}
	filtered := make([]memorySample, 0, len(samples))
	for _, sample := range samples {
		if sample.Timestamp < terminationUnixNS {
			filtered = append(filtered, sample)
		}
	}
	return filtered
}

func lateMemorySampleCount(samples []memorySample, terminationUnixNS int64) int {
	if terminationUnixNS <= 0 {
		return 0
	}
	late := 0
	for _, sample := range samples {
		if sample.Timestamp > terminationUnixNS+int64(2*time.Second) {
			late++
		}
	}
	return late
}

func distinctWorkingSetValues(samples []memorySample) int {
	values := make(map[int64]struct{}, len(samples))
	for _, sample := range samples {
		values[sample.Working] = struct{}{}
	}
	return len(values)
}

// extractMemorySamplesFromRequests preserves arrival order and validates each
// working-set point against the current run, Pod UID, container identity, and
// actual container lifetime. Usage points are optional and are joined only
// when they independently share the exact series identity and source time.
func extractMemorySamplesFromRequests(
	requests []metricRequestObservation,
	cluster, runID string,
	expectedPodUIDs, expectedContainerIDs map[string]string,
	lifetimes map[string]podObservation,
) (map[string][]memorySample, map[string]reportMemoryQuality) {
	samples := make(map[string][]memorySample, len(javaFixtures))
	quality := make(map[string]reportMemoryQuality, len(javaFixtures))
	seen := make(map[metricValueKey]int64)
	sampleIndex := make(map[metricSeriesKey]int)
	usageValues := make(map[metricSeriesKey]int64)
	lastTimestamp := make(map[string]int64)
	for _, fixture := range javaFixtures {
		name := fixtureName(fixture.Major)
		samples[name] = nil
		quality[name] = reportMemoryQuality{CollectorRestartFree: true}
	}
	for _, request := range requests {
		for _, point := range request.Points {
			if point.Metric != "container.memory.usage" && point.Metric != "container.memory.working_set" {
				continue
			}
			if point.Cluster != cluster {
				continue
			}
			name := point.PodName
			if fixtureForPod(name) == 0 {
				continue
			}
			if point.RunID != runID {
				if point.RunID == "" && point.Metric == "container.memory.working_set" {
					q := quality[name]
					q.PodIdentityAmbiguity++
					quality[name] = q
				}
				continue
			}
			q := quality[name]
			expectedUID := expectedPodUIDs[name]
			if expectedUID == "" || point.PodUID == "" || point.PodUID != expectedUID {
				q.PodIdentityAmbiguity++
				quality[name] = q
				continue
			}
			if point.ContainerName != workloadContainerName {
				if point.ContainerName != "POD" {
					q.PodIdentityAmbiguity++
					quality[name] = q
				}
				continue
			}
			containerID := normalizeContainerID(point.ContainerID)
			if expectedID := normalizeContainerID(expectedContainerIDs[name]); expectedID != "" {
				// The pinned Collector currently supplies Pod UID, container name,
				// and run ID but may omit container.id. Those fields uniquely identify
				// this single-container workload. If an ID is present, still require
				// it to match the Pod's current container.
				if containerID != "" && expectedID != containerID {
					q.PodIdentityAmbiguity++
					quality[name] = q
					continue
				}
			}
			if !point.ValueValid || point.TimeUnixNano == 0 || point.TimeUnixNano > math.MaxInt64 || point.Value < 0 {
				q.InvalidMeasurements++
				quality[name] = q
				continue
			}
			timestamp := int64(point.TimeUnixNano)
			if point.Metric == "container.memory.working_set" {
				if previous, ok := lastTimestamp[name]; ok && timestamp < previous {
					q.TimestampRegressions++
				}
				if previous, ok := lastTimestamp[name]; !ok || timestamp > previous {
					lastTimestamp[name] = timestamp
				}
			}
			lifetime := lifetimes[name]
			if lifetime.ContainerStartNS <= 0 || lifetime.TerminationUnixNS <= 0 {
				q.DiscardedInvalidLifecycleSamples++
				quality[name] = q
				continue
			}
			if timestamp < lifetime.ContainerStartNS {
				q.SamplesBeforeContainerStart++
				q.DiscardedInvalidLifecycleSamples++
				quality[name] = q
				continue
			}
			if timestamp >= lifetime.TerminationUnixNS {
				q.SamplesAfterTermination++
				q.DiscardedInvalidLifecycleSamples++
				quality[name] = q
				continue
			}
			series := metricSeriesKey{
				fixture: name, podUID: point.PodUID, container: point.ContainerName,
				containerID: containerID, timestamp: timestamp,
			}
			valueKey := metricValueKey{metric: point.Metric, series: series}
			if previous, exists := seen[valueKey]; exists {
				if previous == point.Value {
					q.IdenticalDuplicates++
				} else {
					q.ConflictingDuplicates++
				}
				quality[name] = q
				continue
			}
			seen[valueKey] = point.Value
			if point.Metric == "container.memory.usage" {
				usageValues[series] = point.Value
				if index, ok := sampleIndex[series]; ok {
					samples[name][index].Usage = point.Value
					samples[name][index].HasUsage = true
				}
				quality[name] = q
				continue
			}
			sample := memorySample{
				Timestamp: timestamp, Working: point.Value, PodUID: point.PodUID,
				Container: point.ContainerName, ContainerID: containerID,
				ArrivalSequence: request.Sequence, HostReceivedUnixNS: request.HostReceivedUnixNS,
				HostElapsedSinceRun: request.HostElapsedNS,
			}
			if usage, ok := usageValues[series]; ok {
				sample.Usage = usage
				sample.HasUsage = true
			}
			sampleIndex[series] = len(samples[name])
			samples[name] = append(samples[name], sample)
			quality[name] = q
		}
	}
	for _, fixture := range javaFixtures {
		name := fixtureName(fixture.Major)
		q := quality[name]
		q.SampleCount = len(samples[name])
		q.DistinctValues = distinctWorkingSetValues(samples[name])
		quality[name] = q
	}
	return samples, quality
}

func findSharedTimestampGaps(results []fixtureResult) []sharedTimestampGap {
	type candidate struct {
		start    int64
		end      int64
		fixtures map[string]struct{}
	}
	var candidates []candidate
	for _, result := range results {
		timestamps := make([]int64, 0, len(result.Observation.RawMemorySamples))
		for _, sample := range result.Observation.RawMemorySamples {
			timestamps = append(timestamps, sample.TimestampUnixNano)
		}
		sort.Slice(timestamps, func(i, j int) bool { return timestamps[i] < timestamps[j] })
		for index := 1; index < len(timestamps); index++ {
			start, end := timestamps[index-1], timestamps[index]
			if end-start <= int64(3*time.Second) {
				continue
			}
			matched := -1
			for candidateIndex := range candidates {
				item := &candidates[candidateIndex]
				if start <= item.end && end >= item.start {
					matched = candidateIndex
					break
				}
			}
			if matched < 0 {
				candidates = append(candidates, candidate{
					start: start, end: end, fixtures: map[string]struct{}{result.Fixture: {}},
				})
				continue
			}
			item := &candidates[matched]
			if start < item.start {
				item.start = start
			}
			if end > item.end {
				item.end = end
			}
			item.fixtures[result.Fixture] = struct{}{}
		}
	}
	shared := make([]sharedTimestampGap, 0, len(candidates))
	for _, item := range candidates {
		if len(item.fixtures) < 2 {
			continue
		}
		fixtures := make([]string, 0, len(item.fixtures))
		for fixture := range item.fixtures {
			fixtures = append(fixtures, fixture)
		}
		sort.Strings(fixtures)
		shared = append(shared, sharedTimestampGap{StartUnixNano: item.start, EndUnixNano: item.end, Fixtures: fixtures})
	}
	sort.Slice(shared, func(i, j int) bool { return shared[i].StartUnixNano < shared[j].StartUnixNano })
	return shared
}

func normalizeContainerID(value string) string {
	return strings.TrimPrefix(value, "containerd://")
}

func memoryQualityForSamples(samples []memorySample, lifetime podObservation, quality reportMemoryQuality, interval time.Duration) reportMemoryQuality {
	if interval <= 0 || lifetime.ContainerStartNS <= 0 || lifetime.TerminationUnixNS <= lifetime.ContainerStartNS {
		quality.SampleCount = 0
		quality.DistinctValues = 0
		quality.AcceptedInvalidLifecycleSamples = len(samples)
		quality.CoverageRatio = 0
		quality.SuitableForDistribution = false
		return quality
	}
	ordered := make([]int64, 0, len(samples))
	coveredBuckets := make(map[int64]struct{}, len(samples))
	validSamples := make([]memorySample, 0, len(samples))
	for _, sample := range samples {
		if sample.Timestamp < lifetime.ContainerStartNS || sample.Timestamp >= lifetime.TerminationUnixNS {
			quality.AcceptedInvalidLifecycleSamples++
			continue
		}
		validSamples = append(validSamples, sample)
		ordered = append(ordered, sample.Timestamp)
		bucket := (sample.Timestamp - lifetime.ContainerStartNS) / int64(interval)
		coveredBuckets[bucket] = struct{}{}
	}
	quality.SampleCount = len(validSamples)
	quality.DistinctValues = distinctWorkingSetValues(validSamples)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	for index := 1; index < len(ordered); index++ {
		gap := ordered[index] - ordered[index-1]
		if gap > quality.LargestGapMS*int64(time.Millisecond) {
			quality.LargestGapMS = gap / int64(time.Millisecond)
		}
		if gap > int64(3*time.Second) {
			quality.GapsOver3s++
		}
	}
	lifetimeNS := lifetime.TerminationUnixNS - lifetime.ContainerStartNS
	coveredNS := int64(len(coveredBuckets)) * int64(interval)
	if coveredNS > lifetimeNS {
		coveredNS = lifetimeNS
	}
	quality.CoverageRatio = float64(coveredNS) / float64(lifetimeNS)
	quality.SuitableForDistribution = len(validSamples) > 0 && quality.CoverageRatio >= 0.90 &&
		quality.LargestGapMS <= 3000 && quality.ConflictingDuplicates == 0 &&
		quality.AcceptedInvalidLifecycleSamples == 0 && quality.InvalidMeasurements == 0 &&
		quality.PodIdentityAmbiguity == 0 && quality.CollectorRestartFree
	return quality
}

func uint64Value(value *commonpb.AnyValue) (uint64, bool) {
	if number, ok := intValue(value); ok && number >= 0 {
		return uint64(number), true
	}
	if value == nil {
		return 0, false
	}
	parsed, err := strconv.ParseUint(value.GetStringValue(), 10, 64)
	return parsed, err == nil
}

func cgroupIDString(value *commonpb.AnyValue) string {
	if value == nil {
		return ""
	}
	if text := value.GetStringValue(); text != "" {
		return text
	}
	if number, ok := intValue(value); ok && number >= 0 {
		return fmt.Sprintf("0x%x", uint64(number))
	}
	return ""
}

func startTimeMatches(observed, expected, tolerance uint64) bool {
	if expected == 0 {
		return false
	}
	if observed > expected {
		return observed-expected <= tolerance
	}
	return expected-observed <= tolerance
}

func collectLogEvidence(resources []*logspb.ResourceLogs, cluster string, fixtures map[string]*fixtureEvidence, runtimeByPID map[int64]runtimeIdentity, expectedPodUIDs map[string]string) {
	for _, resourceLogs := range resources {
		resourceAttrs := resourceAttributes(resourceLogs.GetResource())
		if stringValue(resourceAttrs["cluster"]) != cluster {
			continue
		}
		for _, scope := range resourceLogs.GetScopeLogs() {
			for _, record := range scope.GetLogRecords() {
				attrs := recordAttributes(record)
				body := logBody(record.GetBody())
				if name, observation, ok := decodePodObject(body); ok {
					if expectedUID := expectedPodUIDs[name]; expectedUID != "" && observation.UID != expectedUID {
						continue
					}
					fixture := fixtures[name]
					if fixture != nil {
						mergePodObservation(&fixture.Pod, observation)
					}
					continue
				}
				if stringValue(resourceAttrs["service.name"]) != "jccf" {
					continue
				}
				eventName := record.GetEventName()
				if eventName != "jccf.compatibility.predicted" && eventName != "jccf.fingerprint.failed" {
					continue
				}
				pid, ok := intValue(attrs["process.pid"])
				if !ok {
					continue
				}
				identity, ok := runtimeByPID[pid]
				if !ok {
					continue
				}
				startTime, ok := uint64Value(attrs["jccf.process.start_time_ns"])
				if !ok || !startTimeMatches(startTime, identity.StartTimeNS, identity.ToleranceNS) {
					continue
				}
				name := identity.Fixture
				fixture := fixtures[name]
				if fixture == nil {
					continue
				}
				if eventName == "jccf.fingerprint.failed" {
					code, codeOK := intValue(attrs["jccf.error.code"])
					cgroupID := cgroupIDString(attrs["jccf.cgroup.id"])
					if codeOK && fixture.FingerprintError == nil {
						fixture.FingerprintError = &fingerprintErrorObservation{
							PID: pid, StartTimeNS: startTime, CgroupID: cgroupID, ErrorCode: code,
						}
					}
					continue
				}
				version := stringValue(attrs["jccf.jvm.version"])
				if majorFromVersion(version) == fixtureForPod(name) && fixture.Finding == nil {
					fixture.Finding = &findingObservation{
						PID: pid, StartTimeNS: startTime, CgroupID: cgroupIDString(attrs["jccf.cgroup.id"]),
						Version: version, Vendor: stringValue(attrs["jccf.jvm.vendor"]),
						Support:              stringValue(attrs["jccf.compatibility.status"]),
						Risk:                 stringValue(attrs["jccf.prediction.risk"]),
						Evidence:             stringValue(attrs["jccf.fingerprint.evidence"]),
						ObservedTimeUnixNano: int64(record.GetObservedTimeUnixNano()),
					}
				}
			}
		}
	}
}

func mergePodObservation(target *podObservation, update podObservation) {
	if update.UID != "" {
		target.UID = update.UID
	}
	if update.Phase != "" {
		target.Phase = update.Phase
	}
	if update.RestartCount > target.RestartCount {
		target.RestartCount = update.RestartCount
	}
	if update.ContainerStartNS != 0 {
		target.ContainerStartNS = update.ContainerStartNS
	}
	if update.TerminationReason != "" {
		target.TerminationReason = update.TerminationReason
	}
	if update.TerminationUnixNS != 0 {
		target.TerminationUnixNS = update.TerminationUnixNS
	}
	if update.ExitCode != nil {
		target.ExitCode = update.ExitCode
	}
	if update.OOMKilled != nil {
		target.OOMKilled = update.OOMKilled
	}
}

func observationsFromOTLP(receiver *otlpReceiver, cluster string, runtimeByPID map[int64]runtimeIdentity, expectedPodUIDs, expectedContainerIDs map[string]string, samplingInterval time.Duration) map[string]*fixtureEvidence {
	fixtures := podAndPredictionEvidenceFromOTLP(receiver, cluster, runtimeByPID, expectedPodUIDs)
	samples, quality := extractMemorySamplesFromRequests(
		receiver.metricIngestionSnapshot(), cluster, receiver.runID,
		expectedPodUIDs, expectedContainerIDs, podLifetimes(fixtures),
	)
	for name, item := range fixtures {
		item.Samples = samples[name]
		item.MemoryQuality = quality[name]
		item.MemoryQuality = memoryQualityForSamples(item.Samples, item.Pod, item.MemoryQuality, samplingInterval)
	}
	return fixtures
}

func podAndPredictionEvidenceFromOTLP(receiver *otlpReceiver, cluster string, runtimeByPID map[int64]runtimeIdentity, expectedPodUIDs map[string]string) map[string]*fixtureEvidence {
	fixtures := make(map[string]*fixtureEvidence, len(javaFixtures))
	for _, fixture := range javaFixtures {
		fixtures[fixtureName(fixture.Major)] = &fixtureEvidence{}
	}
	logs, _ := receiver.snapshot()
	currentRunLogs := make([]*logspb.ResourceLogs, 0, len(logs))
	for _, resourceLogs := range logs {
		attrs := resourceAttributes(resourceLogs.GetResource())
		if stringValue(attrs["cluster"]) != cluster || receiver.runID != "" && stringValue(attrs["jccf.run.id"]) != receiver.runID {
			continue
		}
		currentRunLogs = append(currentRunLogs, resourceLogs)
	}
	collectLogEvidence(currentRunLogs, cluster, fixtures, runtimeByPID, expectedPodUIDs)
	return fixtures
}

func podLifetimes(fixtures map[string]*fixtureEvidence) map[string]podObservation {
	lifetimes := make(map[string]podObservation, len(fixtures))
	for name, item := range fixtures {
		lifetimes[name] = item.Pod
	}
	return lifetimes
}

func otlpSummary(receiver *otlpReceiver) string {
	logs, _ := receiver.snapshot()
	receiver.mu.RLock()
	resourceMetrics := receiver.metricResourceCount
	dataPoints := receiver.metricDataPointCount
	receiver.mu.RUnlock()
	resourceLogs, logRecords, jccfRecords, jccfFindings := 0, 0, 0, 0
	events := make(map[string]int)
	errorCodes := make(map[int64]int)
	var errorDetails []string
	var firstEvidence string
	for _, batch := range logs {
		resourceLogs++
		resourceAttrs := resourceAttributes(batch.GetResource())
		for _, scope := range batch.GetScopeLogs() {
			logRecords += len(scope.GetLogRecords())
			for _, record := range scope.GetLogRecords() {
				attrs := recordAttributes(record)
				event := record.GetEventName()
				if stringValue(resourceAttrs["service.name"]) == "jccf" {
					jccfRecords++
					events[event]++
					if code, ok := intValue(attrs["jccf.error.code"]); ok {
						errorCodes[code]++
					}
					if event == "jccf.fingerprint.failed" {
						pid, _ := intValue(attrs["process.pid"])
						start, _ := uint64Value(attrs["jccf.process.start_time_ns"])
						errorDetails = append(errorDetails, fmt.Sprintf("fingerprint_failed pid=%d start_time_ns=%d cgroup_id=%s code=%d",
							pid, start, cgroupIDString(attrs["jccf.cgroup.id"]), mustIntValue(attrs["jccf.error.code"])))
					} else if event == "jccf.compatibility.predicted" {
						pid, _ := intValue(attrs["process.pid"])
						errorDetails = append(errorDetails, fmt.Sprintf("predicted pid=%d version=%q status=%q risk=%q",
							pid, stringValue(attrs["jccf.jvm.version"]), stringValue(attrs["jccf.compatibility.status"]),
							stringValue(attrs["jccf.prediction.risk"])))
					}
					if firstEvidence == "" {
						firstEvidence = stringValue(attrs["jccf.fingerprint.evidence"])
					}
				}
				if event == "jccf.compatibility.predicted" {
					jccfFindings++
				}
			}
		}
	}
	return fmt.Sprintf("OTLP receiver got %d ResourceLogs/%d records including %d JCCF records (events=%v, errors=%v, findings=%d, details=%v, first evidence=%q) and %d ResourceMetrics/%d data points",
		resourceLogs, logRecords, jccfRecords, events, errorCodes, jccfFindings, errorDetails, firstEvidence, resourceMetrics, dataPoints)
}

func mustIntValue(value *commonpb.AnyValue) int64 {
	number, _ := intValue(value)
	return number
}

func TestMemoryMetricExtraction(t *testing.T) {
	requests := []metricRequestObservation{{Sequence: 1, HostReceivedUnixNS: 111, HostElapsedNS: 222, Points: []metricPointObservation{
		{Cluster: "jccf-135", RunID: "run-a", PodName: "java-12", PodUID: "uid-current", ContainerName: "java", Metric: "container.memory.usage", TimeUnixNano: 99, Value: 70, ValueValid: true},
		{Cluster: "jccf-135", RunID: "run-a", PodName: "java-12", PodUID: "uid-current", ContainerName: "java", Metric: "container.memory.working_set", TimeUnixNano: 100, Value: 50, ValueValid: true},
		{Cluster: "jccf-135", RunID: "run-a", PodName: "java-12", PodUID: "uid-current", ContainerName: "java", Metric: "container.memory.working_set", TimeUnixNano: 101, Value: 55, ValueValid: true},
		{Cluster: "jccf-135", RunID: "run-a", PodName: "java-12", PodUID: "uid-previous", ContainerName: "java", Metric: "container.memory.working_set", TimeUnixNano: 102, Value: 999, ValueValid: true},
		{Cluster: "jccf-135", RunID: "run-a", PodName: "diagnostic-java-12", PodUID: "uid-diagnostic", ContainerName: "java", Metric: "container.memory.working_set", TimeUnixNano: 103, Value: 999, ValueValid: true},
		{Cluster: "jccf-135", RunID: "run-a", PodName: "java-12", PodUID: "uid-current", ContainerName: "POD", Metric: "container.memory.working_set", TimeUnixNano: 104, Value: 999, ValueValid: true},
	}}}
	samples, _ := extractMemorySamplesFromRequests(requests, "jccf-135", "run-a",
		map[string]string{"java-12": "uid-current"}, nil,
		map[string]podObservation{"java-12": {ContainerStartNS: 50, TerminationUnixNS: 200}})
	if len(samples["java-12"]) != 2 || samples["java-12"][0].Working != 50 || samples["java-12"][1].Working != 55 ||
		samples["java-12"][0].HasUsage || samples["java-12"][0].PodUID != "uid-current" ||
		samples["java-12"][0].HostReceivedUnixNS != 111 || samples["java-12"][0].ArrivalSequence != 1 {
		t.Fatalf("extracted samples = %#v", samples)
	}
	if len(samples) != len(javaFixtures) {
		t.Fatalf("expected an initialized sample slice for each JVM, got %d", len(samples))
	}
}

func TestOTLPMetricsCaptureSourceAndArrivalTimestamps(t *testing.T) {
	started := time.Now()
	receiver := &otlpReceiver{runStarted: started, runID: "run-a"}
	server := httptest.NewServer(receiver)
	defer server.Close()
	request := &collectormetricspb.ExportMetricsServiceRequest{ResourceMetrics: []*metricspb.ResourceMetrics{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			stringAttribute("cluster", "jccf-135"), stringAttribute("jccf.run.id", "run-a"),
			stringAttribute("k8s.pod.name", "java-12"), stringAttribute("k8s.pod.uid", "uid-current"),
			stringAttribute("k8s.container.name", "java"), stringAttribute("container.id", "container-1"),
		}},
		ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{{
			Name: "container.memory.working_set",
			Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{{
				TimeUnixNano: 123456789, Value: &metricspb.NumberDataPoint_AsInt{AsInt: 42},
			}}}},
		}}}},
	}}}
	body, err := proto.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.Post(server.URL+"/v1/metrics", "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/metrics returned %s", response.Status)
	}
	requests := receiver.metricIngestionSnapshot()
	if len(requests) != 1 || requests[0].Sequence != 1 || requests[0].DataPointCount != 1 || len(requests[0].Points) != 1 {
		t.Fatalf("metric request snapshot = %+v", requests)
	}
	got := requests[0]
	point := got.Points[0]
	if got.HostReceivedUnixNS == 0 || got.HostElapsedNS <= 0 {
		t.Fatalf("host arrival timing was not recorded: %+v", got)
	}
	if point.TimeUnixNano != 123456789 || point.Value != 42 || !point.ValueValid ||
		point.Cluster != "jccf-135" || point.RunID != "run-a" || point.PodUID != "uid-current" || point.ContainerID != "container-1" {
		t.Fatalf("OTLP source timestamp or identity was not preserved: %+v", point)
	}
	if !receiver.hasWorkingSetSample("jccf-135", "run-a", "java-12", "uid-current", "container-1") ||
		receiver.hasWorkingSetSample("jccf-135", "run-a", "java-12", "uid-current", "other-container") {
		t.Fatal("working-set readiness did not preserve the container identity")
	}
	if len(got.Resources) != 1 {
		t.Fatalf("resource summary count = %d, want 1", len(got.Resources))
	}
	resource := got.Resources[0]
	if resource.Cluster != "jccf-135" || resource.RunID != "run-a" || resource.PodName != "java-12" ||
		resource.PodUID != "uid-current" || resource.ContainerName != "java" || resource.ContainerID != "container-1" ||
		resource.MetricDataPointCounts["container.memory.working_set"] != 1 ||
		resource.EarliestTimeUnixNano != 123456789 || resource.LatestTimeUnixNano != 123456789 {
		t.Fatalf("compact OTLP resource summary lost identity or source timestamps: %+v", resource)
	}
	encoded, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(encoded, []byte(`"points"`)) || bytes.Contains(encoded, []byte(`"value_valid"`)) {
		t.Fatalf("per-request raw datapoints were duplicated into report diagnostics: %s", encoded)
	}
}

func TestMemoryMetricExtractionTracksLifecycleAndConflicts(t *testing.T) {
	point := func(timestamp uint64, value int64, containerID string) metricPointObservation {
		return metricPointObservation{
			Cluster: "jccf-135", RunID: "run-a", PodName: "java-12", PodUID: "uid-current",
			ContainerName: "java", ContainerID: containerID,
			Metric: "container.memory.working_set", TimeUnixNano: timestamp, Value: value, ValueValid: true,
		}
	}
	requests := []metricRequestObservation{
		{Sequence: 1, Points: []metricPointObservation{point(120, 12, "container-1")}},
		{Sequence: 2, Points: []metricPointObservation{point(110, 11, "container-1")}},
		{Sequence: 3, Points: []metricPointObservation{point(110, 19, "container-1")}},
		{Sequence: 4, Points: []metricPointObservation{point(90, 9, "container-1")}},
		{Sequence: 5, Points: []metricPointObservation{point(210, 21, "container-1")}},
		{Sequence: 6, Points: []metricPointObservation{point(130, 13, "wrong-container")}},
		{Sequence: 7, Points: []metricPointObservation{point(140, 14, "")}},
	}
	samples, quality := extractMemorySamplesFromRequests(requests, "jccf-135", "run-a",
		map[string]string{"java-12": "uid-current"}, map[string]string{"java-12": "container-1"},
		map[string]podObservation{"java-12": {ContainerStartNS: 100, TerminationUnixNS: 200}})
	got := quality["java-12"]
	if len(samples["java-12"]) != 3 || samples["java-12"][0].Timestamp != 120 ||
		samples["java-12"][1].Timestamp != 110 || samples["java-12"][2].Timestamp != 140 ||
		samples["java-12"][2].ContainerID != "" {
		t.Fatalf("working samples lost their OTLP arrival order: %+v", samples["java-12"])
	}
	if got.TimestampRegressions != 4 || got.ConflictingDuplicates != 1 || got.SamplesBeforeContainerStart != 1 ||
		got.SamplesAfterTermination != 1 || got.PodIdentityAmbiguity != 1 {
		t.Fatalf("quality counters = %+v; want four regressions, one conflict, before/after sample, and one mismatched-ID error", got)
	}
}

func TestCalibrationOTLPSamplesAllowMissingContainerID(t *testing.T) {
	point := func(timestamp uint64, containerID string) metricPointObservation {
		return metricPointObservation{
			Cluster: "jccf-135", RunID: "run-a", PodName: "calibration-java-9", PodUID: "uid-current",
			ContainerName: "java", ContainerID: containerID, Metric: "container.memory.working_set",
			TimeUnixNano: timestamp, Value: 42, ValueValid: true,
		}
	}
	requests := []metricRequestObservation{{Points: []metricPointObservation{
		point(100, ""),
		point(101, "container-1"),
		point(102, "wrong-container"),
	}}}
	got := calibrationOTLPSamples(requests, "jccf-135", "calibration-java-9", "uid-current", "container-1", "run-a")
	if len(got) != 2 || got[0].TimestampUnixNS != 100 || got[1].TimestampUnixNS != 101 {
		t.Fatalf("calibration OTLP samples = %+v; want missing-ID and matching-ID samples only", got)
	}
}

func TestParseLimaClockSyncLogFiltersMeasurementWindow(t *testing.T) {
	logs := strings.Join([]string{
		`{"time":"2026-11-28T03:00:00-05:00","level":"info","msg":"Time sync: drift 0ms within threshold"}`,
		`{"time":"2026-11-28T03:00:10-05:00","level":"info","msg":"Time sync: guest clock adjusted (was 62759ms off)"}`,
		`{"time":"2026-11-28T03:00:20-05:00","level":"info","msg":"Time sync: drift 0ms within threshold"}`,
		`{"time":"2026-11-28T03:00:30-05:00","level":"info","msg":"Time sync: guest clock adjusted (was 1ms off)"}`,
	}, "\n")
	start := time.Date(2026, 11, 28, 3, 0, 10, 0, time.FixedZone("PET", -5*60*60))
	end := start.Add(10 * time.Second)
	events, err := parseLimaClockSyncLog(strings.NewReader(logs), start, end)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || !strings.Contains(events[0], "62759ms off") || !strings.Contains(events[1], "drift 0ms") {
		t.Fatalf("measurement-window clock events = %q", events)
	}
}

func TestServiceRestartDeltaReportsK3sKubeletRestarts(t *testing.T) {
	start := guestClockSnapshot{VMAvailable: true, K3sServiceRestarts: 2}
	end := guestClockSnapshot{VMAvailable: true, K3sServiceRestarts: 3}
	if got := serviceRestartDelta(start, end); got != 1 {
		t.Fatalf("service restart delta = %d, want 1", got)
	}
	if got := serviceRestartDelta(start, guestClockSnapshot{VMAvailable: true, K3sServiceRestarts: 2}); got != 0 {
		t.Fatalf("service restart delta without a restart = %d, want 0", got)
	}
	if got := serviceRestartDelta(start, guestClockSnapshot{VMAvailable: true, K3sServiceRestarts: 1}); got != -1 {
		t.Fatalf("decreasing service counter delta = %d, want unavailable", got)
	}
	if got := serviceRestartDelta(guestClockSnapshot{}, end); got != -1 {
		t.Fatalf("incomplete service snapshots delta = %d, want unavailable", got)
	}
}

func TestMemoryQualityUsesObservedLifetime(t *testing.T) {
	start := int64(10 * time.Second)
	end := start + int64(10*time.Second)
	samples := make([]memorySample, 10)
	for index := range samples {
		samples[index].Timestamp = start + int64(index)*int64(time.Second)
	}
	quality := memoryQualityForSamples(samples, podObservation{ContainerStartNS: start, TerminationUnixNS: end},
		reportMemoryQuality{CollectorRestartFree: true}, time.Second)
	if quality.CoverageRatio != 1 || quality.LargestGapMS != 1000 || !quality.SuitableForDistribution {
		t.Fatalf("full lifetime coverage = %+v", quality)
	}
	sparse := make([]memorySample, 0, len(samples)/2)
	for index := 0; index < len(samples); index += 2 {
		sparse = append(sparse, samples[index])
	}
	quality = memoryQualityForSamples(sparse, podObservation{ContainerStartNS: start, TerminationUnixNS: end},
		reportMemoryQuality{CollectorRestartFree: true}, time.Second)
	if quality.CoverageRatio != 0.5 || quality.LargestGapMS != 2000 || quality.SuitableForDistribution {
		t.Fatalf("sparse lifetime coverage = %+v", quality)
	}
	quality = memoryQualityForSamples(samples, podObservation{ContainerStartNS: start, TerminationUnixNS: end},
		reportMemoryQuality{CollectorRestartFree: true, DiscardedInvalidLifecycleSamples: 2}, time.Second)
	if !quality.SuitableForDistribution || quality.DiscardedInvalidLifecycleSamples != 2 {
		t.Fatalf("discarded out-of-lifetime candidates affected valid samples: %+v", quality)
	}
	invalid := append(append([]memorySample(nil), samples...), memorySample{Timestamp: end, Working: 1})
	quality = memoryQualityForSamples(invalid, podObservation{ContainerStartNS: start, TerminationUnixNS: end},
		reportMemoryQuality{CollectorRestartFree: true}, time.Second)
	if quality.SuitableForDistribution || quality.AcceptedInvalidLifecycleSamples != 1 || quality.SampleCount != len(samples) {
		t.Fatalf("out-of-lifetime accepted sample passed quality gate: %+v", quality)
	}
}

func TestCgroupCalibrationParserRetainsMemoryStatAndEvents(t *testing.T) {
	data := []byte("1700000000000000000\t42.5\t1000\tanon=600,inactive_file=100,file=200\tlow=0,high=0,max=1,oom=0,oom_kill=0,\n")
	points := parseCgroupMemorySamples(data)
	if len(points) != 1 {
		t.Fatalf("parsed %d cgroup points, want 1", len(points))
	}
	point := points[0]
	if point.MemoryCurrentBytes != 1000 || point.InactiveFileBytes != 100 || point.WorkingSetEstimateBytes != 900 ||
		point.MemoryStatBytes["anon"] != 600 || point.MemoryEventsLocal["oom_kill"] != 0 {
		t.Fatalf("cgroup diagnostic point lost source values: %+v", point)
	}
}

func TestCalibrationSamplesAreBoundedByContainerLifetime(t *testing.T) {
	calibration := samplingCalibration{
		ContainerStartUnixNS: int64(10 * time.Second), TerminationUnixNS: int64(20 * time.Second),
		KernelSamples:  []calibrationPoint{{TimestampUnixNS: int64(9 * time.Second)}, {TimestampUnixNS: int64(10 * time.Second)}, {TimestampUnixNS: int64(20 * time.Second)}, {TimestampUnixNS: int64(21 * time.Second)}},
		KubeletSamples: []kubeletCalibrationPoint{{TimestampUnixNS: int64(9 * time.Second)}, {TimestampUnixNS: int64(15 * time.Second)}, {TimestampUnixNS: int64(21 * time.Second)}},
		OTLPSamples:    []otlpCalibrationPoint{{TimestampUnixNS: int64(9 * time.Second)}, {TimestampUnixNS: int64(15 * time.Second)}, {TimestampUnixNS: int64(21 * time.Second)}},
	}
	filterCalibrationLifetime(&calibration)
	if len(calibration.KernelSamples) != 1 || len(calibration.KubeletSamples) != 1 || len(calibration.OTLPSamples) != 1 ||
		calibration.KernelSamplesOutsideLifetime != 3 || calibration.KubeletSamplesOutsideLifetime != 2 || calibration.OTLPSamplesOutsideLifetime != 2 {
		t.Fatalf("calibration lifetime filter = %+v", calibration)
	}
}

func TestCollectorExportFailureDetection(t *testing.T) {
	if !collectorExportFailure("2026-11-28T00:00:00Z error exporting failed; will retry") {
		t.Fatal("Collector export retry was not identified")
	}
	if collectorExportFailure("Everything is ready. Begin running and processing data.") {
		t.Fatal("Collector startup line was classified as an export failure")
	}
}

func TestPreparedCollectorConfigMatchesRun(t *testing.T) {
	config := "processors:\n  resource/observation:\n    attributes:\n      - key: cluster\n        value: jccf-135\n        action: upsert\n      - key: jccf.run.id\n        value: jccf-run-a\n        action: upsert\n"
	if !preparedCollectorConfigMatchesRun(config, "jccf-135", "jccf-run-a") {
		t.Fatal("Make-generated resource attributes were not recognized")
	}
	if preparedCollectorConfigMatchesRun(config, "jccf-134", "jccf-run-a") {
		t.Fatal("Collector config for a different cluster was accepted")
	}
	if preparedCollectorConfigMatchesRun(config, "jccf-135", "jccf-run-b") {
		t.Fatal("Collector config for a different run was accepted")
	}
}

func TestSamplingCalibrationChecksAllSourcesAndObservedCadence(t *testing.T) {
	calibration := passingSamplingCalibration()
	if !calibrationPreservesRamp(calibration) {
		t.Fatal("matching kernel, Kubelet, cAdvisor, and OTLP ramps should pass calibration")
	}
	evaluation := chooseSamplingInterval([]samplingCalibration{calibration})
	if !evaluation.CalibrationPassed || evaluation.SelectedInterval != 1000 || calibrationCoverageIntervalMS(evaluation) != 1000 {
		t.Fatalf("1-second calibration selection = %+v", evaluation)
	}
	fast := passingSamplingCalibration()
	fast.CollectionIntervalMS = 16
	for index := range fast.KubeletSamples {
		fast.KubeletSamples[index].TimestampUnixNS = int64(time.Second) + int64(index)*16*int64(time.Millisecond)
	}
	for index := range fast.CadvisorSamples {
		fast.CadvisorSamples[index].SourceTimestampNS = int64(time.Second) + int64(index)*16*int64(time.Millisecond)
	}
	for index := range fast.OTLPSamples {
		fast.OTLPSamples[index].HostReceivedNS = int64(time.Second) + int64(index)*16*int64(time.Millisecond)
	}
	updateCalibrationRates(&fast)
	evaluation = chooseSamplingInterval([]samplingCalibration{fast, calibration})
	if !evaluation.RateTargetReached || evaluation.SelectedInterval != 16 {
		t.Fatalf("60 Hz candidate selection = %+v", evaluation)
	}
	if evaluation.SelectedEffectiveMS != 16 {
		t.Fatalf("selected delivery interval = %d ms, want 16 ms", evaluation.SelectedEffectiveMS)
	}
	staleSource := fast
	for index := range staleSource.KubeletSamples {
		staleSource.KubeletSamples[index].TimestampUnixNS = int64(index+1) * int64(time.Second)
	}
	for index := range staleSource.CadvisorSamples {
		staleSource.CadvisorSamples[index].SourceTimestampNS = int64(index+1) * int64(time.Second)
	}
	updateCalibrationRates(&staleSource)
	evaluation = chooseSamplingInterval([]samplingCalibration{staleSource})
	if evaluation.RateTargetReached || staleSource.EffectiveSourceFrequencyHz >= 60 {
		t.Fatalf("Collector cadence was mistaken for source freshness: %+v", evaluation)
	}
	calibration.KernelSamples[len(calibration.KernelSamples)-1].WorkingSetEstimateBytes += memoryLimit
	if calibrationPreservesRamp(calibration) {
		t.Fatal("calibration accepted a kernel range inconsistent with Kubelet and OTLP")
	}
}

func TestSamplingCalibrationFallbackReportsEffectiveDeliveryInterval(t *testing.T) {
	candidate := samplingCalibration{
		CollectionIntervalMS: 16,
		OTLPSamples: []otlpCalibrationPoint{
			{HostReceivedNS: int64(time.Second)},
			{HostReceivedNS: int64(1100 * time.Millisecond)},
			{HostReceivedNS: int64(1200 * time.Millisecond)},
		},
	}
	evaluation := chooseSamplingInterval([]samplingCalibration{candidate})
	if evaluation.CalibrationPassed {
		t.Fatal("incomplete calibration unexpectedly passed")
	}
	if evaluation.SelectedInterval != 16 || evaluation.SelectedEffectiveMS != 100 {
		t.Fatalf("inconclusive calibration selection = %+v; want requested 16 ms and effective 100 ms", evaluation)
	}
}

func TestCalibrationResourceOverheadUsesBaselineDelta(t *testing.T) {
	baseline := samplingCalibration{
		CollectionIntervalMS: 1000,
		ResourceOverhead: calibrationResourceUsage{
			DurationMS: 10000, KubeletCPUPercent: 20, CollectorCPUPercent: 5,
			KubeletRSSBytes: 1000, CollectorRSSBytes: 2000,
		},
	}
	candidate := samplingCalibration{
		CollectionIntervalMS: 16,
		ResourceOverhead: calibrationResourceUsage{
			DurationMS: 10000, MaxAdditionalCPUPercent: 50,
			KubeletCPUPercent: 55, CollectorCPUPercent: 15,
			KubeletRSSBytes: 1500, CollectorRSSBytes: 2500,
		},
	}
	applyCalibrationResourceBaseline(&candidate, baseline)
	usage := candidate.ResourceOverhead
	if !usage.Acceptable || usage.AdditionalCPUPercent != 45 ||
		usage.AdditionalKubeletRSSBytes != 500 || usage.AdditionalCollectorRSSBytes != 500 {
		t.Fatalf("relative resource overhead = %+v; want 45%% CPU and 500-byte RSS deltas", usage)
	}
	candidate.ResourceOverhead.KubeletCPUPercent = 80
	applyCalibrationResourceBaseline(&candidate, baseline)
	if candidate.ResourceOverhead.Acceptable {
		t.Fatalf("candidate above 50%% additional CPU was accepted: %+v", candidate.ResourceOverhead)
	}
}

func TestSamplingCandidatesAreBoundedAndOrdered(t *testing.T) {
	want := []time.Duration{16 * time.Millisecond, 25 * time.Millisecond, 50 * time.Millisecond,
		100 * time.Millisecond, 250 * time.Millisecond, 500 * time.Millisecond, time.Second}
	if !reflect.DeepEqual(samplingCandidates, want) {
		t.Fatalf("sampling candidates = %v; want %v", samplingCandidates, want)
	}
}

func TestCadvisorParserRetainsOnlyExplicitSourceTimestamps(t *testing.T) {
	body := []byte("# HELP container_memory_working_set_bytes Working set\n" +
		"container_memory_working_set_bytes{namespace=\"jccf\",pod=\"calibration-java-9-16ms\",container=\"java\"} 1.2345e+04 1764300000123\n" +
		"container_memory_working_set_bytes{namespace=\"jccf\",pod=\"calibration-java-9-16ms\",container=\"java\"} 12346\n" +
		"container_memory_working_set_bytes{namespace=\"other\",pod=\"calibration-java-9-16ms\",container=\"java\"} 9 1764300000124\n")
	received := int64(1764300001000000000)
	points, err := parseCadvisorWorkingSet(body, received, "calibration-java-9-16ms", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(points) != 2 || points[0].WorkingSetBytes != 12345 || !points[0].SourceTimestampSet ||
		points[0].SourceTimestampNS != 1764300000123*int64(time.Millisecond) || points[1].SourceTimestampSet ||
		points[0].HostReceivedUnixNS != received {
		t.Fatalf("parsed cAdvisor samples = %+v", points)
	}
}

func TestCadvisorParserMatchesContainerIDWhenNameLabelIsEmpty(t *testing.T) {
	containerID := "containerd://0123456789abcdef"
	body := []byte("container_memory_working_set_bytes{namespace=\"jccf\",pod=\"calibration-java-9-16ms\",container=\"\",name=\"0123456789abcdef\",id=\"/kubepods.slice/cri-containerd-0123456789abcdef.scope\",image=\"example/java\"} 12345 1764300000123\n" +
		"container_memory_working_set_bytes{namespace=\"jccf\",pod=\"calibration-java-9-16ms\",container=\"\",name=\"ffffffffffffffff\",id=\"/kubepods.slice/cri-containerd-ffffffffffffffff.scope\",image=\"example/java\"} 999 1764300000124\n")
	points, err := parseCadvisorWorkingSet(body, 1764300001000000000, "calibration-java-9-16ms", containerID)
	if err != nil {
		t.Fatal(err)
	}
	if len(points) != 1 || points[0].WorkingSetBytes != 12345 || points[0].ContainerID != containerID ||
		!points[0].SourceTimestampSet || points[0].ContainerName != "" {
		t.Fatalf("cAdvisor identity match = %+v", points)
	}
}

func passingSamplingCalibration() samplingCalibration {
	calibration := samplingCalibration{
		CollectionIntervalMS: 1000, PodUID: "uid", MemoryLimitBytes: memoryLimit, CollectorRestarts: 0,
		ContainerStartUnixNS: int64(time.Second), TerminationUnixNS: int64(17 * time.Second),
		ResourceOverhead: calibrationResourceUsage{DurationMS: 16000, Acceptable: true},
	}
	for index := 0; index < 16; index++ {
		timestamp := int64(index+1) * int64(time.Second)
		value := int64(20+index*3) << 20
		calibration.KernelSamples = append(calibration.KernelSamples, calibrationPoint{
			TimestampUnixNS: timestamp, WorkingSetEstimateBytes: value,
		})
		calibration.KubeletSamples = append(calibration.KubeletSamples, kubeletCalibrationPoint{
			TimestampUnixNS: timestamp, WorkingSetBytes: uint64(value),
		})
		calibration.CadvisorSamples = append(calibration.CadvisorSamples, cadvisorCalibrationPoint{
			HostReceivedUnixNS: timestamp, SourceTimestampNS: timestamp, SourceTimestampSet: true,
			PodName: "calibration", ContainerName: workloadContainerName, WorkingSetBytes: value,
		})
		calibration.OTLPSamples = append(calibration.OTLPSamples, otlpCalibrationPoint{
			TimestampUnixNS: timestamp, HostReceivedNS: timestamp, WorkingSetBytes: value,
		})
	}
	updateCalibrationRates(&calibration)
	return calibration
}

func TestMemorySamplesStopAtPodTermination(t *testing.T) {
	samples := []memorySample{
		{Timestamp: 10, Working: 100},
		{Timestamp: 20, Working: 200},
		{Timestamp: 21, Working: 300},
		{Timestamp: 2_000_000_021, Working: 400},
		{Timestamp: 2_000_000_022, Working: 500},
	}
	got := samplesThroughTermination(samples, 20)
	if len(got) != 1 || got[0].Timestamp != 10 {
		t.Fatalf("samples through termination = %#v", got)
	}
	if samples[2].Timestamp != 21 {
		t.Fatalf("filter mutated source samples: %#v", samples)
	}
	if late := lateMemorySampleCount(samples, 20); late != 2 {
		t.Fatalf("late sample count = %d, want 2 samples more than 2 seconds after termination", late)
	}
	got = samplesThroughTermination(samples, 0)
	if len(got) != len(samples) {
		t.Fatalf("unknown termination filtered samples: %#v", got)
	}
	if late := lateMemorySampleCount(samples, 0); late != 0 {
		t.Fatalf("unknown termination has %d late samples, want 0", late)
	}
}

func TestDecodeWrappedKubernetesObjects(t *testing.T) {
	tests := []struct {
		name       string
		object     map[string]any
		wantName   string
		wantPhase  string
		wantReason string
		wantOOM    bool
	}{
		{
			name: "pod status",
			object: map[string]any{
				"kind":     "Pod",
				"metadata": map[string]any{"name": "java-9"},
				"status": map[string]any{
					"phase": "Failed",
					"containerStatuses": []any{map[string]any{
						"state": map[string]any{"terminated": map[string]any{
							"reason": "OOMKilled", "exitCode": 137, "finishedAt": "2026-11-25T12:00:00.123456789Z",
						}},
					}},
				},
			},
			wantName: "java-9", wantPhase: "Failed", wantReason: "OOMKilled", wantOOM: true,
		},
		{
			name: "event identity",
			object: map[string]any{
				"kind":           "Event",
				"metadata":       map[string]any{"name": "java-9.123"},
				"involvedObject": map[string]any{"name": "java-9"},
				"reason":         "OOMKilling",
			},
			wantName: "java-9", wantOOM: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			body, err := json.Marshal(map[string]any{"type": "MODIFIED", "object": test.object})
			if err != nil {
				t.Fatal(err)
			}
			name, observation, ok := decodePodObject(string(body))
			if !ok {
				t.Fatalf("decodePodObject(%s) returned no observation", body)
			}
			if name != test.wantName || observation.Phase != test.wantPhase || observation.TerminationReason != test.wantReason {
				t.Fatalf("decoded %q, %+v; want %q, phase %q, reason %q", name, observation, test.wantName, test.wantPhase, test.wantReason)
			}
			if observation.OOMKilled == nil || *observation.OOMKilled != test.wantOOM {
				t.Fatalf("OOMKilled = %v, want %t", observation.OOMKilled, test.wantOOM)
			}
			if test.wantReason == "OOMKilled" && observation.TerminationUnixNS != time.Date(2026, 11, 25, 12, 0, 0, 123456789, time.UTC).UnixNano() {
				t.Fatalf("termination timestamp = %d, want parsed finishedAt", observation.TerminationUnixNS)
			}
		})
	}
}

func TestExporterPublishesTypedOTLPAttributes(t *testing.T) {
	receiver := &otlpReceiver{}
	server := httptest.NewServer(receiver)
	defer server.Close()
	logs := exporter{endpoint: server.URL + "/v1/logs", cluster: "jccf-134", client: server.Client()}
	item := finding{
		kernelTimeNS: 10, startTimeNS: math.MaxUint64, cgroupID: math.MaxUint64, pid: 40, tgid: 41,
		major: 12, minor: 0, update: 2, build: 10, eventType: eventFinding,
		hotspot: true, support: "unsupported", risk: "memory_limit",
		vendor: "AdoptOpenJDK", version: "12.0.2+10", evidence: "ELF runtime metadata",
	}
	if err := logs.export(context.Background(), item); err != nil {
		t.Fatal(err)
	}
	resourceLogs, _ := receiver.snapshot()
	if len(resourceLogs) != 1 {
		t.Fatalf("received %d ResourceLogs, want 1", len(resourceLogs))
	}
	if got := stringValue(resourceAttributes(resourceLogs[0].GetResource())["cluster"]); got != "jccf-134" {
		t.Fatalf("cluster = %q, want jccf-134", got)
	}
	resourceAttrs := resourceAttributes(resourceLogs[0].GetResource())
	if got := stringValue(resourceAttrs["service.name"]); got != "jccf" {
		t.Fatalf("resource service.name = %q, want jccf", got)
	}
	record := resourceLogs[0].GetScopeLogs()[0].GetLogRecords()[0]
	attrs := recordAttributes(record)
	if record.GetEventName() != "jccf.compatibility.predicted" {
		t.Fatalf("EventName = %q", record.GetEventName())
	}
	if record.GetTimeUnixNano() != 0 || record.GetObservedTimeUnixNano() == 0 {
		t.Fatalf("event and observed timestamps = %d/%d; monotonic kernel time must not be presented as Unix time",
			record.GetTimeUnixNano(), record.GetObservedTimeUnixNano())
	}
	if _, repeated := attrs["service.name"]; repeated {
		t.Fatal("service.name was repeated on the LogRecord")
	}
	if got, ok := intValue(attrs["process.pid"]); !ok || got != 41 {
		t.Fatalf("process.pid = (%d, %v), want (41, true)", got, ok)
	}
	if got := stringValue(attrs["jccf.process.start_time_ns"]); got != strconv.FormatUint(math.MaxUint64, 10) {
		t.Fatalf("process start identity = %q, want exact unsigned value", got)
	}
	if got := stringValue(attrs["jccf.cgroup.id"]); got != "0xffffffffffffffff" {
		t.Fatalf("cgroup ID = %q, want canonical unsigned hexadecimal", got)
	}
	if got := stringValue(attrs["jccf.jvm.version"]); got != "12.0.2+10" {
		t.Fatalf("jccf.jvm.version = %q", got)
	}
	if got := stringValue(attrs["jccf.compatibility.status"]); got != "unsupported" {
		t.Fatalf("support = %q", got)
	}
	if got := stringValue(attrs["jccf.prediction.risk"]); got != "memory_limit" {
		t.Fatalf("risk = %q", got)
	}
	for _, forbidden := range []string{
		"jccf.phase", "phase", "jccf.event", "process.executable.name", "process.thread.id",
		"jccf.jvm.major", "jccf.jvm.minor", "jccf.jvm.update", "jccf.jvm.build", "jccf.kernel.timestamp_ns",
		"jccf.hotspot", "jccf.cgroup.v2.support", "jccf.predicted.risk", "jccf.evidence",
		"process.runtime.name", "process.runtime.version", "process.runtime.description",
	} {
		if _, found := attrs[forbidden]; found {
			t.Errorf("redundant or non-contract attribute %q was emitted", forbidden)
		}
	}
}

func TestExporterSeparatesFingerprintErrorFromPrediction(t *testing.T) {
	receiver := &otlpReceiver{}
	server := httptest.NewServer(receiver)
	defer server.Close()
	logs := exporter{endpoint: server.URL + "/v1/logs", cluster: "jccf-134", client: server.Client()}
	item := finding{
		startTimeNS: 5, cgroupID: 0xabc, pid: 40, tgid: 41,
		major: 12, eventType: eventError, errorCode: 2,
		support: "unsupported", risk: "memory_limit", version: "12.0.2", vendor: "AdoptOpenJDK",
	}
	if err := logs.export(context.Background(), item); err != nil {
		t.Fatal(err)
	}
	resourceLogs, _ := receiver.snapshot()
	record := resourceLogs[0].GetScopeLogs()[0].GetLogRecords()[0]
	attrs := recordAttributes(record)
	if record.GetEventName() != "jccf.fingerprint.failed" {
		t.Fatalf("error EventName = %q", record.GetEventName())
	}
	if _, ok := intValue(attrs["jccf.error.code"]); !ok || mustIntValue(attrs["jccf.error.code"]) != 2 {
		t.Fatalf("error code attribute = %v", attrs["jccf.error.code"])
	}
	for _, forbidden := range []string{
		"jccf.compatibility.status", "jccf.prediction.risk", "jccf.jvm.version", "jccf.jvm.vendor", "jccf.fingerprint.evidence",
	} {
		if _, found := attrs[forbidden]; found {
			t.Errorf("fingerprinting error fabricated prediction attribute %q", forbidden)
		}
	}
}

func TestCgroupIDUsesIntegerWhenSignedOTLPCanPreserveIt(t *testing.T) {
	attribute := cgroupIDAttribute(0xabc)
	value, ok := intValue(attribute.GetValue())
	if !ok || value != 0xabc {
		t.Fatalf("safe cgroup ID = (%d, %v), want exact OTLP int64", value, ok)
	}
	large := cgroupIDAttribute(math.MaxUint64)
	if got := stringValue(large.GetValue()); got != "0xffffffffffffffff" {
		t.Fatalf("large cgroup ID = %q, want canonical hexadecimal", got)
	}
}

func TestCollectLogEvidenceCorrelatesByRuntimePID(t *testing.T) {
	prediction := &logspb.ResourceLogs{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			stringAttribute("cluster", "jccf-134"), stringAttribute("service.name", "jccf"),
		}},
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{
			ObservedTimeUnixNano: 200, EventName: "jccf.compatibility.predicted",
			Attributes: []*commonpb.KeyValue{
				intAttribute("process.pid", 9001), intAttribute("jccf.process.start_time_ns", 1000),
				stringAttribute("jccf.cgroup.id", "0xabc"), stringAttribute("jccf.jvm.version", "12.0.2+10"),
				stringAttribute("jccf.jvm.vendor", "AdoptOpenJDK"), stringAttribute("jccf.compatibility.status", "unsupported"),
				stringAttribute("jccf.prediction.risk", "memory_limit"),
				stringAttribute("jccf.fingerprint.evidence", "ELF version metadata"),
			},
		}}}},
	}
	fixtures := map[string]*fixtureEvidence{"java-12": {}}
	stale := proto.Clone(prediction).(*logspb.ResourceLogs)
	stale.ScopeLogs[0].LogRecords[0].Attributes[1] = intAttribute("jccf.process.start_time_ns", 999)
	collectLogEvidence([]*logspb.ResourceLogs{stale, prediction}, "jccf-134", fixtures,
		map[int64]runtimeIdentity{9001: {Fixture: "java-12", StartTimeNS: 1000}}, map[string]string{"java-12": "uid-current"})
	item := fixtures["java-12"]
	if item.Finding == nil || item.Finding.PID != 9001 || item.Finding.Support != "unsupported" ||
		item.Finding.StartTimeNS != 1000 || item.Finding.CgroupID != "0xabc" || item.Finding.ObservedTimeUnixNano != 200 {
		t.Fatalf("prediction not correlated: %+v", item.Finding)
	}
}

func TestCollectLogEvidenceSeparatesFingerprintError(t *testing.T) {
	resourceLogs := &logspb.ResourceLogs{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			stringAttribute("cluster", "jccf-134"), stringAttribute("service.name", "jccf"),
		}},
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{
			ObservedTimeUnixNano: 200, EventName: "jccf.fingerprint.failed",
			Attributes: []*commonpb.KeyValue{
				intAttribute("process.pid", 9001), intAttribute("jccf.process.start_time_ns", 1000),
				stringAttribute("jccf.cgroup.id", "0xabc"), intAttribute("jccf.error.code", 2),
			},
		}}}},
	}
	fixtures := map[string]*fixtureEvidence{"java-12": {}}
	collectLogEvidence([]*logspb.ResourceLogs{resourceLogs}, "jccf-134", fixtures,
		map[int64]runtimeIdentity{9001: {Fixture: "java-12", StartTimeNS: 1000}}, nil)
	item := fixtures["java-12"]
	if item.Finding != nil || item.FingerprintError == nil || item.FingerprintError.ErrorCode != 2 {
		t.Fatalf("fingerprinting error was confused with a finding: %+v", item)
	}
}

func TestProcessStartIdentityRequiresClockMatch(t *testing.T) {
	if !startTimeMatches(1_000_000_005, 1_000_000_000, 10) {
		t.Fatal("start time inside the kernel tick tolerance was rejected")
	}
	if startTimeMatches(1_000_000_011, 1_000_000_000, 10) {
		t.Fatal("start time outside the kernel tick tolerance was accepted")
	}
	if startTimeMatches(1, 0, 10) {
		t.Fatal("missing expected process start time was accepted")
	}
}

func TestJCMDParsers(t *testing.T) {
	t.Run("find Wait process rather than assuming pid one", func(t *testing.T) {
		pid, err := parseJCMDPID("8192 sun.tools.jcmd.JCmd -l\n42 Wait\n")
		if err != nil || pid != 42 {
			t.Fatalf("parseJCMDPID() = %d, %v; want 42", pid, err)
		}
	})
	t.Run("VM flags output", func(t *testing.T) {
		output := "" +
			"uintx InitialHeapSize = 268435456 {product} {ergonomic}\n" +
			"uintx MaxHeapSize = 536870912 {product} {ergonomic}\n" +
			"bool UseContainerSupport = true {product} {default}\n"
		heap, origin, explicit, err := parseVMFlags(output)
		if err != nil || heap != 536870912 || origin != "ergonomic" || len(explicit) != 0 {
			t.Fatalf("parseVMFlags() = %d, %q, %v, %v", heap, origin, explicit, err)
		}
	})
	t.Run("explicit heap option", func(t *testing.T) {
		heap, origin, explicit, err := parseVMFlags("uintx MaxHeapSize = 1048576 {product} {command line}\n")
		if err != nil || heap != 1048576 || origin != "command line" || len(explicit) != 1 {
			t.Fatalf("explicit MaxHeapSize not retained: %d, %q, %v, %v", heap, origin, explicit, err)
		}
	})
	t.Run("Java 8 default flag syntax", func(t *testing.T) {
		heap, origin, explicit, err := parseVMFlags("uintx MaxHeapSize := 4294967296 {product}\n")
		if err != nil || heap != 4294967296 || origin != "" || len(explicit) != 0 {
			t.Fatalf("parseVMFlags() = %d, %q, %v, %v; want unknown origin", heap, origin, explicit, err)
		}
	})
	t.Run("Java 8 explicit flag syntax", func(t *testing.T) {
		heap, origin, explicit, err := parseVMFlags("uintx MaxHeapSize := 1048576 {product} {command line}\n")
		if err != nil || heap != 1048576 || origin != "command line" || len(explicit) != 1 {
			t.Fatalf("parseVMFlags() = %d, %q, %v, %v", heap, origin, explicit, err)
		}
	})
	t.Run("newer flag type", func(t *testing.T) {
		heap, origin, _, err := parseVMFlags("size_t MaxHeapSize = 3221225472 {product} {ergonomic}\n")
		if err != nil || heap != 3221225472 || origin != "ergonomic" {
			t.Fatalf("parseVMFlags() = %d, %q, %v", heap, origin, err)
		}
	})
	t.Run("missing flag output", func(t *testing.T) {
		if _, _, _, err := parseVMFlags("jcmd: command not supported"); err == nil {
			t.Fatal("parseVMFlags accepted output without MaxHeapSize")
		}
	})
}

func TestFailedDiagnosticPreservesUnknownHeapValue(t *testing.T) {
	diagnostic := reportDiagnostic{
		Source: "jcmd VM.flags -all", Command: "jcmd -l", Success: false,
		FailureReason: "Attach mechanism unavailable", ContainerMemoryLimitBytes: memoryLimit,
	}
	encoded, err := json.Marshal(diagnostic)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["max_heap_bytes"] != nil || decoded["failure_reason"] != diagnostic.FailureReason || decoded["success"] != false {
		t.Fatalf("failed diagnostic did not preserve unknown heap and failure: %s", encoded)
	}
}

func TestWaitIsSilentAndJava8Compatible(t *testing.T) {
	source, err := os.ReadFile("Wait.java")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	if strings.Contains(text, "System.out") || strings.Contains(text, "System.err") {
		t.Fatal("Wait.java contains application-generated diagnostic output")
	}
	for _, expected := range []string{
		"45 * SECOND", "120 * SECOND", "512 * MIB", "8 * MIB", "256 << 10",
		"25_000_000L", "1_250_000_000L",
		"Math.min(Runtime.getRuntime().maxMemory() * 3 / 5, CEILING)",
		"private static volatile List<byte[]> held;", "held.add(block);",
	} {
		if !strings.Contains(text, expected) {
			t.Errorf("Wait.java is missing workload policy %q", expected)
		}
	}
	compiler, err := exec.LookPath("javac")
	if err != nil {
		t.Skip("javac is not installed; Make's prepared Wait.class check enforces Java 8 bytecode")
	}
	directory := t.TempDir()
	command := exec.Command(compiler, "--release", "8", "-d", directory, "Wait.java")
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("javac --release 8 failed: %v\n%s", err, output)
	}
	class, err := os.ReadFile(filepath.Join(directory, "Wait.class"))
	if err != nil {
		t.Fatal(err)
	}
	if len(class) < 8 {
		t.Fatalf("compiled class file has only %d bytes", len(class))
	}
	if version := binary.BigEndian.Uint16(class[6:8]); version != 52 {
		t.Fatalf("Java class version = %d, want Java 8 (52)", version)
	}
}

const (
	presentClusterName = "jccf-134"
	futureClusterName  = "jccf-135"
	presentK3sVersion  = "v1.34.13+k3s1"
	futureK3sVersion   = "v1.35.10+k3s1"
	pinnedKernel       = "7.0.0-42-generic"
	collectorPodName   = "otel-collector"
	experimentLabel    = "jccf.dev/experiment"
)

var (
	e2eMode  = flag.Bool("e2e", false, "run the prepared Lima/K3s experiment")
	labMode  = flag.Bool("lab", false, "leave experiment workloads and JCCF running for inspection")
	stateDir = flag.String("state-dir", "", "Make-owned temporary directory with prepared artifacts and kubeconfigs")
	otlpPort = flag.Int("otlp-port", 14318, "host OTLP/HTTP receiver port")
)

type clusterEnvironment struct {
	name                                string
	runID                               string
	runMetadata                         reportRun
	version                             string
	cgroups                             string
	architecture                        string
	kernel                              string
	kubeconfig                          string
	imageIDs                            map[string]string
	client                              *kubernetes.Clientset
	podUIDs                             map[string]string
	containerID                         map[string]string
	processID                           map[string]int
	processStartTimeNS                  map[string]uint64
	processStartToleranceNS             map[string]uint64
	limits                              map[string]int64
	diagnostics                         map[string]reportDiagnostic
	observationStartUnixNano            int64
	clockStart                          guestClockSnapshot
	clockEnd                            guestClockSnapshot
	measurementClockStart               guestClockSnapshot
	measurementClockEnd                 guestClockSnapshot
	collectorLogSince                   time.Time
	collectorPodUID                     string
	collectorLogFailure                 string
	collectorExportFailures             []string
	collectorRestartsAtStart            int32
	collectorRestartsAtEnd              int32
	collectorRestartsAtMeasurementStart int32
	collectorRestartsAtMeasurementEnd   int32
	hostRunStarted                      time.Time
	samplingEvaluation                  *samplingFrequencyEvaluation
	samplingIntervalMS                  int
	coverageIntervalMS                  int
}

type hostReceiver struct {
	receiver *otlpReceiver
	server   *http.Server
	listener net.Listener
}

type collectedEvidence struct {
	prediction   map[string]*fixtureEvidence
	observations map[string]*fixtureEvidence
}

func TestE2E(t *testing.T) {
	if !*e2eMode {
		t.Skip("pass -e2e to run against the Make-prepared Lima clusters")
	}
	if *labMode {
		t.Skip("use TestLab when -lab is enabled")
	}
	if err := runExperiment(t, false); err != nil {
		t.Fatal(err)
	}
}

func TestLab(t *testing.T) {
	if !*labMode {
		t.Skip("pass -lab to run the inspectable experiment")
	}
	if err := runExperiment(t, true); err != nil {
		t.Fatal(err)
	}
}

func runExperiment(t *testing.T, keepWorkloads bool) (resultErr error) {
	t.Helper()
	if *stateDir == "" {
		return errors.New("Make must pass -state-dir with the prepared artifacts and kubeconfigs")
	}
	if err := verifyPreparedFiles(*stateDir); err != nil {
		return err
	}
	runMetadata, err := readPreparedRunMetadata(*stateDir)
	if err != nil {
		return err
	}
	imageIDs, err := readImageIdentities(*stateDir)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Minute)
	defer cancel()

	runID := runMetadata.ID
	runStarted := time.Now()
	host, err := startHostReceiver(*otlpPort, runStarted, runID)
	if err != nil {
		return err
	}
	defer host.close()

	clusters := []*clusterEnvironment{
		{
			name: presentClusterName, runID: runID, runMetadata: runMetadata, version: presentK3sVersion, cgroups: "v1",
			kubeconfig:  filepath.Join(*stateDir, "kubeconfig-"+presentClusterName),
			imageIDs:    imageIDs,
			podUIDs:     make(map[string]string),
			containerID: make(map[string]string), processID: make(map[string]int),
			processStartTimeNS: make(map[string]uint64), processStartToleranceNS: make(map[string]uint64),
			limits: make(map[string]int64), diagnostics: make(map[string]reportDiagnostic),
			collectorRestartsAtStart: -1, collectorRestartsAtEnd: -1,
			collectorRestartsAtMeasurementStart: -1, collectorRestartsAtMeasurementEnd: -1,
			samplingIntervalMS: 1000,
			coverageIntervalMS: 1000,
		},
		{
			name: futureClusterName, runID: runID, runMetadata: runMetadata, version: futureK3sVersion, cgroups: "v2",
			kubeconfig:  filepath.Join(*stateDir, "kubeconfig-"+futureClusterName),
			imageIDs:    imageIDs,
			podUIDs:     make(map[string]string),
			containerID: make(map[string]string), processID: make(map[string]int),
			processStartTimeNS: make(map[string]uint64), processStartToleranceNS: make(map[string]uint64),
			limits: make(map[string]int64), diagnostics: make(map[string]reportDiagnostic),
			collectorRestartsAtStart: -1, collectorRestartsAtEnd: -1,
			collectorRestartsAtMeasurementStart: -1, collectorRestartsAtMeasurementEnd: -1,
			samplingIntervalMS: 1000,
			coverageIntervalMS: 1000,
		},
	}
	for _, cluster := range clusters {
		cluster.hostRunStarted = runStarted
	}
	report := emptyExperimentReport(clusters)
	reportsWritten := false
	defer func() {
		if resultErr != nil {
			finalizeEnvironmentSnapshots(clusters, runStarted)
		}
		if !keepWorkloads {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cleanupCancel()
			if cleanupErr := cleanupWorkloads(cleanupCtx, clusters); cleanupErr != nil {
				if resultErr == nil {
					resultErr = cleanupErr
				} else {
					resultErr = fmt.Errorf("%w; workload cleanup also failed: %v", resultErr, cleanupErr)
				}
			}
			if stopErr := stopJCCF(cleanupCtx, clusters[0]); stopErr != nil {
				if resultErr == nil {
					resultErr = stopErr
				} else {
					resultErr = fmt.Errorf("%w; JCCF cleanup also failed: %v", resultErr, stopErr)
				}
			}
		}
		if resultErr != nil && !reportsWritten {
			report = evaluatePredictions(host.receiver, clusters)
			report.OK = false
			report.Issues = append(report.Issues, resultErr.Error())
			attachRunDiagnostics(&report, host.receiver)
			if writeErr := writeResults(report); writeErr != nil {
				resultErr = fmt.Errorf("%w; partial results report failed: %v", resultErr, writeErr)
			} else if writeErr := writeFrequencyTrails(report.Results, report.Run); writeErr != nil {
				resultErr = fmt.Errorf("%w; partial SVG failed: %v", resultErr, writeErr)
			}
		}
	}()

	for _, cluster := range clusters {
		if err := verifyEnvironment(ctx, cluster, *otlpPort); err != nil {
			return fmt.Errorf("verify prepared environment %s: %w", cluster.name, err)
		}
		cluster.clockStart = captureGuestClock(ctx, cluster, runStarted)
	}
	preparedPresentConfig := filepath.Join(*stateDir, "collector-jccf-134.yaml")
	if err := ensureCollectorConfig(ctx, clusters[0], preparedPresentConfig); err != nil {
		return fmt.Errorf("verify current-run Collector config for prediction cluster: %w", err)
	}
	// Keep the future cluster's receiver at its 1-second baseline while the
	// prediction phase runs in the other VM. Fast-cadence trials begin during
	// calibration immediately before the observation phase.
	baselineFutureConfig := samplingCollectorConfigPath(*stateDir, time.Second)
	if err := ensureCollectorConfig(ctx, clusters[1], baselineFutureConfig); err != nil {
		return fmt.Errorf("apply baseline Collector interval before prediction phase: %w", err)
	}
	for _, cluster := range clusters {
		count, err := currentCollectorRestartCount(ctx, cluster)
		if err != nil {
			return fmt.Errorf("read Collector restart count after run config verification on %s: %w", cluster.name, err)
		}
		cluster.collectorRestartsAtStart = count
	}
	if err := assertNoJCCFInFuture(ctx, clusters[1], host.receiver); err != nil {
		return err
	}

	classBytes, err := os.ReadFile(filepath.Join(*stateDir, "Wait.class"))
	if err != nil {
		return fmt.Errorf("read Make-built Wait.class: %w", err)
	}
	if err := createWorkloadConfig(ctx, clusters, classBytes); err != nil {
		return err
	}
	if err := runPredictionPhase(ctx, clusters[0], host.receiver); err != nil {
		return fmt.Errorf("present prediction phase: %w", err)
	}
	if err := runObservationPhase(ctx, clusters[1], host.receiver); err != nil {
		return fmt.Errorf("future observation phase: %w", err)
	}
	if err := assertNoJCCFInFuture(ctx, clusters[1], host.receiver); err != nil {
		return err
	}
	finalizeEnvironmentSnapshots(clusters, runStarted)

	report = evaluatePredictions(host.receiver, clusters)
	attachRunDiagnostics(&report, host.receiver)
	if err := writeResults(report); err != nil {
		return err
	}
	if err := writeFrequencyTrails(report.Results, report.Run); err != nil {
		return err
	}
	reportsWritten = true
	if !report.OK {
		return errors.New("experiment evidence is incomplete; partial results were written")
	}
	if !report.MemoryQualityOK {
		return errors.New("experiment completed, but memory evidence failed its quality gates; report was written")
	}
	fmt.Printf("JCCF: %d fixtures; risk_consistent=%d risk_not_observed=%d adverse_outcome=%d inconclusive=%d\n",
		report.Summary["total"], report.Summary["risk_consistent"], report.Summary["risk_not_observed"],
		report.Summary["adverse_outcome"], report.Summary["inconclusive"])
	return nil
}

func finalizeEnvironmentSnapshots(clusters []*clusterEnvironment, runStarted time.Time) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	for _, cluster := range clusters {
		if !cluster.clockEnd.VMAvailable {
			cluster.clockEnd = captureGuestClock(ctx, cluster, runStarted)
		}
		if cluster.collectorRestartsAtEnd < 0 {
			if count, err := currentCollectorRestartCount(ctx, cluster); err == nil {
				cluster.collectorRestartsAtEnd = count
			}
		}
	}
}

func attachRunDiagnostics(report *experimentReport, receiver *otlpReceiver) {
	if receiver == nil {
		return
	}
	report.MetricIngestion = receiver.metricIngestionSnapshot()
	report.MetricDelivery = summarizeMetricDelivery(report.MetricIngestion)
	report.SharedTimestampGaps = findSharedTimestampGaps(report.Results)
}

func summarizeMetricDelivery(requests []metricRequestObservation) metricDeliverySummary {
	summary := metricDeliverySummary{
		RequestCount: len(requests),
		Note:         "Source lag compares guest OTLP timestamps with host wall time; clock diagnostics are required before interpreting it as export delay.",
	}
	lastElapsed := int64(-1)
	lastMetricTime := make(map[string]uint64)
	for _, request := range requests {
		if request.DecodeError != "" {
			summary.DecodeErrors++
		}
		if lastElapsed >= 0 {
			gap := request.HostElapsedNS - lastElapsed
			if gap < 0 {
				summary.HostArrivalTimestampRegressions++
			} else if gap/1_000_000 > summary.LargestHostInterarrivalGapMS {
				summary.LargestHostInterarrivalGapMS = gap / 1_000_000
			}
		}
		lastElapsed = request.HostElapsedNS
		summary.DataPointCount += request.DataPointCount
		for _, point := range request.Points {
			if point.Metric != "container.memory.usage" && point.Metric != "container.memory.working_set" {
				continue
			}
			if point.TimeUnixNano <= math.MaxInt64 {
				lag := request.HostReceivedUnixNS - int64(point.TimeUnixNano)
				if lag < 0 {
					summary.NegativeApparentSourceLags++
				} else {
					lagMS := lag / int64(time.Millisecond)
					if lagMS > summary.LargestApparentSourceLagMS {
						summary.LargestApparentSourceLagMS = lagMS
					}
					if lag > int64(3*time.Second) {
						summary.ApparentSourceLagsOver3s++
					}
				}
			}
			key := strings.Join([]string{point.Cluster, point.RunID, point.PodUID, point.ContainerName, point.Metric}, "/")
			if previous, ok := lastMetricTime[key]; ok && point.TimeUnixNano < previous {
				summary.SourceTimestampRegressions++
			}
			if previous, ok := lastMetricTime[key]; !ok || point.TimeUnixNano > previous {
				lastMetricTime[key] = point.TimeUnixNano
			}
		}
	}
	return summary
}

func captureGuestClock(ctx context.Context, cluster *clusterEnvironment, runStarted time.Time) guestClockSnapshot {
	snapshot := guestClockSnapshot{
		HostWallUnixNS:      time.Now().UTC().UnixNano(),
		HostElapsedSinceRun: time.Since(runStarted).Nanoseconds(),
	}
	command := "set -eu\n" +
		"date -u +%s%N\n" +
		"awk '{print $1}' /proc/uptime\n" +
		"systemctl show k3s --property=NRestarts --value\n" +
		"timedatectl show --property=NTP --value\n" +
		"systemctl show systemd-timesyncd.service --property=ActiveState --value"
	output, err := guestRoot(ctx, cluster, command)
	if err != nil {
		snapshot.FailureReason = err.Error()
		return snapshot
	}
	fields := strings.Fields(string(output))
	if len(fields) != 5 {
		snapshot.FailureReason = fmt.Sprintf("unexpected guest clock output %q", strings.TrimSpace(string(output)))
		return snapshot
	}
	snapshot.GuestWallUnixNS, err = strconv.ParseInt(fields[0], 10, 64)
	if err != nil {
		snapshot.FailureReason = fmt.Sprintf("parse guest wall clock %q: %v", fields[0], err)
		return snapshot
	}
	snapshot.GuestUptimeSeconds, err = strconv.ParseFloat(fields[1], 64)
	if err != nil {
		snapshot.FailureReason = fmt.Sprintf("parse guest boot-relative uptime %q: %v", fields[1], err)
		return snapshot
	}
	restarts, err := strconv.ParseInt(fields[2], 10, 32)
	if err != nil {
		snapshot.FailureReason = fmt.Sprintf("parse K3s service restart count %q: %v", fields[2], err)
		return snapshot
	}
	snapshot.K3sServiceRestarts = int32(restarts)
	if fields[3] != "yes" && fields[3] != "no" {
		snapshot.FailureReason = fmt.Sprintf("unexpected guest NTP state %q", fields[3])
		return snapshot
	}
	snapshot.GuestNTPEnabled = fields[3] == "yes"
	snapshot.GuestTimeSyncService = fields[4]
	snapshot.VMAvailable = true

	journal, err := guestRoot(ctx, cluster, "journalctl -u k3s -u systemd-timesyncd -u chrony --since=-15min --no-pager -o short-iso | tail -n 200")
	if err != nil {
		snapshot.JournalFailureReason = err.Error()
	} else {
		for _, line := range strings.Split(string(journal), "\n") {
			lower := strings.ToLower(line)
			if strings.Contains(lower, "clock") || strings.Contains(lower, "time") || strings.Contains(lower, "ntp") ||
				strings.Contains(lower, "sync") || strings.Contains(lower, "restart") || strings.Contains(lower, "stopped") ||
				strings.Contains(lower, "started") || strings.Contains(lower, "kubelet") {
				snapshot.JournalEvidence = append(snapshot.JournalEvidence, line)
				if len(snapshot.JournalEvidence) == 40 {
					break
				}
			}
		}
	}
	return snapshot
}

func limaClockSyncEvidence(clusterName string, startUnixNS, endUnixNS int64) ([]string, string) {
	if startUnixNS <= 0 || endUnixNS < startUnixNS {
		return nil, "measurement host-clock bounds are invalid"
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return nil, fmt.Sprintf("find Lima state directory: %v", err)
	}
	path := filepath.Join(home, ".lima", clusterName, "ha.stderr.log")
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Sprintf("read Lima hostagent log: %v", err)
	}
	defer file.Close()

	events, err := parseLimaClockSyncLog(file, time.Unix(0, startUnixNS), time.Unix(0, endUnixNS))
	if err != nil {
		return events, err.Error()
	}
	return events, ""
}

func parseLimaClockSyncLog(reader io.Reader, start, end time.Time) ([]string, error) {
	if end.Before(start) {
		return nil, errors.New("Lima clock-log end precedes start")
	}
	var events []string
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.Contains(line, `"msg":"Time sync:`) {
			continue
		}
		var record struct {
			Time string `json:"time"`
			Msg  string `json:"msg"`
		}
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			return events, fmt.Errorf("parse Lima hostagent clock log: %w", err)
		}
		timestamp, err := time.Parse(time.RFC3339Nano, record.Time)
		if err != nil {
			return events, fmt.Errorf("parse Lima hostagent timestamp %q: %w", record.Time, err)
		}
		if !timestamp.Before(start) && !timestamp.After(end) {
			events = append(events, timestamp.UTC().Format(time.RFC3339Nano)+" "+record.Msg)
		}
	}
	if err := scanner.Err(); err != nil {
		return events, fmt.Errorf("scan Lima hostagent clock log: %w", err)
	}
	return events, nil
}

func buildClockDiagnostics(cluster *clusterEnvironment) clusterClockDiagnostics {
	diagnostic := clusterClockDiagnostics{
		Cluster:                      cluster.name,
		Start:                        cluster.clockStart,
		End:                          cluster.clockEnd,
		MeasurementStart:             cluster.measurementClockStart,
		MeasurementEnd:               cluster.measurementClockEnd,
		CollectorRestartCountAtStart: cluster.collectorRestartsAtStart,
		CollectorRestartCountAtEnd:   cluster.collectorRestartsAtEnd,
		Interpretation:               "Clock and restart deltas are diagnostic observations; they do not by themselves identify the cause of a metric gap.",
	}
	diagnostic.GuestNTPDisabled = !cluster.measurementClockStart.GuestNTPEnabled &&
		!cluster.measurementClockEnd.GuestNTPEnabled &&
		cluster.measurementClockStart.GuestTimeSyncService == "inactive" &&
		cluster.measurementClockEnd.GuestTimeSyncService == "inactive"
	diagnostic.LimaClockSyncEvents, diagnostic.LimaClockSyncLogError = limaClockSyncEvidence(
		cluster.name, cluster.measurementClockStart.HostWallUnixNS, cluster.measurementClockEnd.HostWallUnixNS)
	if cluster.collectorRestartsAtMeasurementStart >= 0 &&
		cluster.collectorRestartsAtMeasurementEnd >= cluster.collectorRestartsAtMeasurementStart {
		diagnostic.CollectorRestartsDuringMeasurement = cluster.collectorRestartsAtMeasurementEnd - cluster.collectorRestartsAtMeasurementStart
	}
	if cluster.collectorRestartsAtStart >= 0 && cluster.collectorRestartsAtEnd >= cluster.collectorRestartsAtStart {
		diagnostic.CollectorRestartsDuringRun = cluster.collectorRestartsAtEnd - cluster.collectorRestartsAtStart
	}
	diagnostic.KubeletRestartsDuringRun = serviceRestartDelta(diagnostic.Start, diagnostic.End)
	diagnostic.KubeletRestartsDuringMeasurement = serviceRestartDelta(diagnostic.MeasurementStart, diagnostic.MeasurementEnd)
	diagnostic.CollectorExportFailureCount = len(cluster.collectorExportFailures)
	diagnostic.CollectorExportFailureLines = append([]string(nil), cluster.collectorExportFailures...)
	diagnostic.CollectorLogFailure = cluster.collectorLogFailure
	if diagnostic.Start.VMAvailable && diagnostic.End.VMAvailable {
		diagnostic.HostWallDeltaNS = diagnostic.End.HostWallUnixNS - diagnostic.Start.HostWallUnixNS
		diagnostic.GuestWallDeltaNS = diagnostic.End.GuestWallUnixNS - diagnostic.Start.GuestWallUnixNS
		diagnostic.GuestUptimeDeltaNS = int64(math.Round((diagnostic.End.GuestUptimeSeconds - diagnostic.Start.GuestUptimeSeconds) * 1e9))
		diagnostic.HostMonotonicDeltaNS = diagnostic.End.HostElapsedSinceRun - diagnostic.Start.HostElapsedSinceRun
		diagnostic.GuestWallVsHostWallDeltaNS = diagnostic.GuestWallDeltaNS - diagnostic.HostWallDeltaNS
		diagnostic.GuestWallVsUptimeDeltaNS = diagnostic.GuestWallDeltaNS - diagnostic.GuestUptimeDeltaNS
		diagnostic.GuestUptimeVsHostDeltaNS = diagnostic.GuestUptimeDeltaNS - diagnostic.HostMonotonicDeltaNS
	} else {
		diagnostic.Interpretation = "Experiment clock snapshots are incomplete; VM availability or guest command execution failed."
	}
	if diagnostic.MeasurementStart.VMAvailable && diagnostic.MeasurementEnd.VMAvailable {
		diagnostic.MeasurementHostWallDeltaNS = diagnostic.MeasurementEnd.HostWallUnixNS - diagnostic.MeasurementStart.HostWallUnixNS
		diagnostic.MeasurementGuestWallDeltaNS = diagnostic.MeasurementEnd.GuestWallUnixNS - diagnostic.MeasurementStart.GuestWallUnixNS
		diagnostic.MeasurementGuestUptimeDeltaNS = int64(math.Round((diagnostic.MeasurementEnd.GuestUptimeSeconds - diagnostic.MeasurementStart.GuestUptimeSeconds) * 1e9))
		diagnostic.MeasurementHostMonotonicDeltaNS = diagnostic.MeasurementEnd.HostElapsedSinceRun - diagnostic.MeasurementStart.HostElapsedSinceRun
		diagnostic.MeasurementGuestWallVsHostWallDeltaNS = diagnostic.MeasurementGuestWallDeltaNS - diagnostic.MeasurementHostWallDeltaNS
		diagnostic.MeasurementGuestWallVsUptimeDeltaNS = diagnostic.MeasurementGuestWallDeltaNS - diagnostic.MeasurementGuestUptimeDeltaNS
		diagnostic.MeasurementGuestUptimeVsHostDeltaNS = diagnostic.MeasurementGuestUptimeDeltaNS - diagnostic.MeasurementHostMonotonicDeltaNS
	} else {
		diagnostic.Interpretation += " Measurement-window clock snapshots are incomplete."
	}
	if !diagnostic.GuestNTPDisabled {
		diagnostic.Interpretation += " Guest NTP was enabled or systemd-timesyncd was active during the measurement window."
	}
	return diagnostic
}

// K3s runs Kubelet in-process, so the systemd K3s restart counter is the
// available host-side count of Kubelet restarts during the same interval.
func serviceRestartDelta(start, end guestClockSnapshot) int32 {
	if !start.VMAvailable || !end.VMAvailable || end.K3sServiceRestarts < start.K3sServiceRestarts {
		return -1
	}
	return end.K3sServiceRestarts - start.K3sServiceRestarts
}

func verifyPreparedFiles(directory string) error {
	names := []string{"jccf", "fingerprint.o", "Wait.class", "image-identities.tsv", "run-id", "source-digest", "collector-config-digest"}
	names = append(names, samplingCollectorConfigNames()...)
	for _, name := range names {
		info, err := os.Stat(filepath.Join(directory, name))
		if err != nil {
			return fmt.Errorf("Make-prepared artifact %s is missing: %w", name, err)
		}
		if !info.Mode().IsRegular() || info.Size() == 0 {
			return fmt.Errorf("Make-prepared artifact %s is not a nonempty regular file", name)
		}
	}
	classBytes, err := os.ReadFile(filepath.Join(directory, "Wait.class"))
	if err != nil {
		return fmt.Errorf("read Wait.class: %w", err)
	}
	if len(classBytes) < 8 || !bytes.Equal(classBytes[:4], []byte{0xca, 0xfe, 0xba, 0xbe}) {
		return errors.New("Wait.class is not a valid Java class file")
	}
	if major := binary.BigEndian.Uint16(classBytes[6:8]); major != 52 {
		return fmt.Errorf("Wait.class has class-file version %d, want Java 8 version 52", major)
	}
	return nil
}

func readPreparedRunMetadata(directory string) (reportRun, error) {
	read := func(name string) (string, error) {
		contents, err := os.ReadFile(filepath.Join(directory, name))
		if err != nil {
			return "", fmt.Errorf("read Make-prepared %s: %w", name, err)
		}
		return strings.TrimSpace(string(contents)), nil
	}
	runID, err := read("run-id")
	if err != nil {
		return reportRun{}, err
	}
	sourceDigest, err := read("source-digest")
	if err != nil {
		return reportRun{}, err
	}
	collectorConfigDigest, err := read("collector-config-digest")
	if err != nil {
		return reportRun{}, err
	}
	if runID == "" || strings.ContainsAny(runID, " \t\r\n") {
		return reportRun{}, fmt.Errorf("invalid Make-prepared run ID %q", runID)
	}
	if !isSHA256(sourceDigest) || !isSHA256(collectorConfigDigest) {
		return reportRun{}, errors.New("Make-prepared source or Collector configuration digest is malformed")
	}
	currentSourceDigest, err := digestSourceFiles()
	if err != nil {
		return reportRun{}, err
	}
	if sourceDigest != currentSourceDigest {
		return reportRun{}, fmt.Errorf("Make source digest %s does not match current source %s", sourceDigest, currentSourceDigest)
	}
	currentCollectorDigest, err := digestCollectorConfigs(directory)
	if err != nil {
		return reportRun{}, err
	}
	if collectorConfigDigest != currentCollectorDigest {
		return reportRun{}, fmt.Errorf("Make Collector config digest %s does not match current config %s", collectorConfigDigest, currentCollectorDigest)
	}
	return reportRun{
		ID: runID, SourceDigest: sourceDigest, CollectorConfigDigest: collectorConfigDigest,
		CollectorImage: collectorImage, CollectorDigest: collectorDigest,
	}, nil
}

func digestSourceFiles() (string, error) {
	hash := sha256.New()
	for _, name := range []string{"Makefile", "fingerprint.c", "main.go", "main_test.go", "Wait.java", "go.mod", "go.sum"} {
		file, err := os.Open(name)
		if err != nil {
			return "", fmt.Errorf("open source file %s for digest: %w", name, err)
		}
		if _, err := io.Copy(hash, file); err != nil {
			file.Close()
			return "", fmt.Errorf("digest source file %s: %w", name, err)
		}
		if err := file.Close(); err != nil {
			return "", fmt.Errorf("close source file %s: %w", name, err)
		}
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func digestCollectorConfigs(directory string) (string, error) {
	hash := sha256.New()
	for _, name := range samplingCollectorConfigNames() {
		file, err := os.Open(filepath.Join(directory, name))
		if err != nil {
			return "", fmt.Errorf("open Collector configuration %s: %w", name, err)
		}
		if _, err := io.Copy(hash, file); err != nil {
			file.Close()
			return "", fmt.Errorf("digest Collector configuration %s: %w", name, err)
		}
		if err := file.Close(); err != nil {
			return "", fmt.Errorf("close Collector configuration %s: %w", name, err)
		}
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func samplingCollectorConfigNames() []string {
	names := []string{"collector-jccf-134.yaml"}
	for _, interval := range samplingCandidates {
		name := "collector-jccf-135-" + interval.String() + ".yaml"
		if interval == time.Second {
			name = "collector-jccf-135.yaml"
		}
		names = append(names, name)
	}
	return names
}

func samplingCollectorConfigPath(directory string, interval time.Duration) string {
	name := "collector-jccf-135-" + interval.String() + ".yaml"
	if interval == time.Second {
		name = "collector-jccf-135.yaml"
	}
	return filepath.Join(directory, name)
}

func isSHA256(value string) bool {
	if len(value) != sha256.Size*2 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func readImageIdentities(directory string) (map[string]string, error) {
	data, err := os.ReadFile(filepath.Join(directory, "image-identities.tsv"))
	if err != nil {
		return nil, fmt.Errorf("read Make-prepared image identities: %w", err)
	}
	identities := make(map[string]string, len(javaFixtures)+1)
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		fields := strings.Split(line, "\t")
		if len(fields) != 3 {
			return nil, fmt.Errorf("invalid Make-prepared image identity %q", line)
		}
		key, pinnedDigest, imageID := fields[0], fields[1], fields[2]
		expectedPin := ""
		if key == "collector" {
			expectedPin = collectorDigest
		} else {
			for _, fixture := range javaFixtures {
				if strconv.Itoa(fixture.Major) == key {
					expectedPin = fixture.Digest
					break
				}
			}
		}
		if expectedPin == "" || pinnedDigest != expectedPin {
			return nil, fmt.Errorf("Make image pin for %s is %q, want %q", key, pinnedDigest, expectedPin)
		}
		if !validSHA256Digest(imageID) {
			return nil, fmt.Errorf("Make image identity for %s has invalid config digest %q", key, imageID)
		}
		if _, exists := identities[key]; exists {
			return nil, fmt.Errorf("duplicate Make image identity for %s", key)
		}
		identities[key] = imageID
	}
	if len(identities) != len(javaFixtures)+1 {
		return nil, fmt.Errorf("Make prepared %d image identities, want %d", len(identities), len(javaFixtures)+1)
	}
	return identities, nil
}

func validSHA256Digest(digest string) bool {
	if len(digest) != len("sha256:")+64 || !strings.HasPrefix(digest, "sha256:") {
		return false
	}
	for _, digit := range strings.TrimPrefix(digest, "sha256:") {
		if digit < '0' || digit > '9' && (digit < 'a' || digit > 'f') {
			return false
		}
	}
	return true
}

func emptyExperimentReport(clusters []*clusterEnvironment) experimentReport {
	report := experimentReport{
		SchemaVersion:               8,
		Experiment:                  "jccf",
		ProcessStartTimeClockDomain: "CLOCK_MONOTONIC nanoseconds since boot from Linux task_struct.start_time; not Unix time",
		Environment: environmentReport{
			Architecture: "amd64",
			Present: phaseEnvironment{
				K3s: clusters[0].version, Cgroups: clusters[0].cgroups, JCCF: true,
			},
			Future: phaseEnvironment{
				K3s: clusters[1].version, Cgroups: clusters[1].cgroups, JCCF: false,
			},
		},
		Workload: reportWorkload{
			Pods: len(javaFixtures), MemoryLimitBytes: memoryLimit,
			SamplingIntervalMS: 16, RequestedSamplingIntervalMS: 16, DurationSeconds: workloadSeconds,
			PredictionWindowSecs: predictionSeconds, AllocationCeiling: allocationCeiling,
			AllocationTarget:  "min(Runtime.maxMemory()*3/5, 512 MiB), evaluated independently for each JVM",
			AllocationPattern: "staircase_retained_heap",
			AllocationChunk:   allocationChunk, AllocationIntervalMS: allocationIntervalMS,
			AllocationStepBytes: allocationStep, AllocationHoldMS: allocationHoldMS,
			TargetActiveSamples: targetActiveSamples,
		},
		Visualization: frequencyTrailsParameters(),
		Summary:       map[string]int{"total": len(javaFixtures)},
	}
	if len(clusters) > 0 {
		report.Run = clusters[0].runMetadata
	}
	return report
}

func startHostReceiver(port int, runStarted time.Time, runID string) (*hostReceiver, error) {
	listener, err := net.Listen("tcp", net.JoinHostPort("0.0.0.0", strconv.Itoa(port)))
	if err != nil {
		return nil, fmt.Errorf("listen for OTLP on port %d: %w", port, err)
	}
	receiver := &otlpReceiver{runStarted: runStarted, runID: runID}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(writer, "ok\n")
	})
	mux.Handle("/", receiver)
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	host := &hostReceiver{receiver: receiver, server: server, listener: listener}
	go func() { _ = server.Serve(listener) }()
	return host, nil
}

func (host *hostReceiver) close() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = host.server.Shutdown(ctx)
}

func verifyEnvironment(ctx context.Context, cluster *clusterEnvironment, receiverPort int) error {
	config, err := clientcmd.BuildConfigFromFlags("", cluster.kubeconfig)
	if err != nil {
		return fmt.Errorf("read Make-prepared kubeconfig %s: %w", cluster.kubeconfig, err)
	}
	cluster.client, err = kubernetes.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("create Kubernetes client: %w", err)
	}

	version, err := cluster.client.Discovery().ServerVersion()
	if err != nil {
		return fmt.Errorf("query Kubernetes API version: %w", err)
	}
	if version.GitVersion != cluster.version {
		return fmt.Errorf("Kubernetes API reports %s, want %s", version.GitVersion, cluster.version)
	}
	nodes, err := cluster.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("list Kubernetes nodes: %w", err)
	}
	if len(nodes.Items) != 1 || nodes.Items[0].Name != cluster.name {
		return fmt.Errorf("cluster has nodes %v, want the single Lima node %s", nodeNames(nodes.Items), cluster.name)
	}
	node := nodes.Items[0]
	if node.Status.NodeInfo.Architecture != "amd64" {
		return fmt.Errorf("node architecture is %q, want amd64", node.Status.NodeInfo.Architecture)
	}
	if node.Status.NodeInfo.KubeletVersion != cluster.version {
		return fmt.Errorf("node kubelet reports %s, want %s", node.Status.NodeInfo.KubeletVersion, cluster.version)
	}
	ready := false
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady && condition.Status == corev1.ConditionTrue {
			ready = true
		}
	}
	if !ready {
		return errors.New("Kubernetes node is not Ready")
	}

	output, err := guestRoot(ctx, cluster, "uname -r; uname -m; stat -fc %T /sys/fs/cgroup")
	if err != nil {
		return fmt.Errorf("read guest kernel and cgroup metadata: %w", err)
	}
	fields := strings.Fields(string(output))
	if len(fields) != 3 {
		return fmt.Errorf("unexpected guest kernel metadata %q", output)
	}
	cluster.kernel = fields[0]
	if cluster.kernel != pinnedKernel {
		return fmt.Errorf("guest kernel is %s, want pinned kernel %s", cluster.kernel, pinnedKernel)
	}
	if fields[1] != "x86_64" {
		return fmt.Errorf("guest architecture is %s, want x86_64", fields[1])
	}
	cluster.architecture = "amd64"
	if err := verifyCgroupMode(ctx, cluster, fields[2]); err != nil {
		return err
	}
	if _, err := guestRoot(ctx, cluster, "test -s /sys/kernel/btf/vmlinux && bpftool feature probe kernel >/dev/null"); err != nil {
		return fmt.Errorf("guest BTF or BPF support is unavailable: %w", err)
	}

	namespace, err := cluster.client.CoreV1().Namespaces().Get(ctx, workNamespace, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get experiment namespace: %w", err)
	}
	if namespace.DeletionTimestamp != nil {
		return errors.New("experiment namespace is terminating")
	}
	if err := waitForPod(ctx, cluster, collectorPodName, true, 3*time.Minute); err != nil {
		return fmt.Errorf("Collector Pod is not ready: %w", err)
	}
	collector, err := cluster.client.CoreV1().Pods(workNamespace).Get(ctx, collectorPodName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get prepared Collector Pod: %w", err)
	}
	if len(collector.Spec.Containers) != 1 || podImage(collector) != "docker.io/"+collectorImage {
		return fmt.Errorf("Collector uses unexpected image %q", podImage(collector))
	}
	if len(collector.Status.ContainerStatuses) != 1 || imageDigestFromID(podImageID(collector)) != cluster.imageIDs["collector"] {
		return fmt.Errorf("Collector image ID does not match the config digest for pinned image %s: %q", collectorDigest, podImageID(collector))
	}
	cluster.collectorRestartsAtStart = collectorRestartCount(collector)
	if err := verifyHostOTLPRoute(ctx, cluster, receiverPort); err != nil {
		return err
	}
	return nil
}

func nodeNames(nodes []corev1.Node) []string {
	names := make([]string, 0, len(nodes))
	for _, node := range nodes {
		names = append(names, node.Name)
	}
	return names
}

func podImage(pod *corev1.Pod) string {
	if pod == nil || len(pod.Spec.Containers) == 0 {
		return ""
	}
	return pod.Spec.Containers[0].Image
}

func podImageID(pod *corev1.Pod) string {
	if pod == nil || len(pod.Status.ContainerStatuses) == 0 {
		return ""
	}
	return pod.Status.ContainerStatuses[0].ImageID
}

func collectorRestartCount(pod *corev1.Pod) int32 {
	if pod == nil {
		return -1
	}
	var count int32
	for _, status := range pod.Status.ContainerStatuses {
		count += status.RestartCount
	}
	return count
}

func currentCollectorRestartCount(ctx context.Context, cluster *clusterEnvironment) (int32, error) {
	pod, err := cluster.client.CoreV1().Pods(workNamespace).Get(ctx, collectorPodName, metav1.GetOptions{})
	if err != nil {
		return -1, err
	}
	if len(pod.Status.ContainerStatuses) != 1 {
		return -1, fmt.Errorf("Collector Pod has %d container statuses", len(pod.Status.ContainerStatuses))
	}
	return collectorRestartCount(pod), nil
}

func collectCollectorExportFailures(ctx context.Context, cluster *clusterEnvironment) {
	if cluster.collectorLogFailure != "" {
		return
	}
	if cluster.collectorLogSince.IsZero() || cluster.collectorPodUID == "" {
		cluster.collectorLogFailure = "measurement start time or Collector Pod UID is unavailable"
		return
	}
	pod, err := cluster.client.CoreV1().Pods(workNamespace).Get(ctx, collectorPodName, metav1.GetOptions{})
	if err != nil {
		cluster.collectorLogFailure = "read Collector Pod after measurement: " + err.Error()
		return
	}
	if string(pod.UID) != cluster.collectorPodUID {
		cluster.collectorLogFailure = fmt.Sprintf("Collector Pod UID changed during measurement: %s -> %s", cluster.collectorPodUID, pod.UID)
		return
	}
	since := metav1.NewTime(cluster.collectorLogSince)
	options := &corev1.PodLogOptions{Container: "collector", SinceTime: &since}
	stream, err := cluster.client.CoreV1().Pods(workNamespace).GetLogs(collectorPodName, options).Stream(ctx)
	if err != nil {
		cluster.collectorLogFailure = "read Collector logs: " + err.Error()
		return
	}
	defer stream.Close()
	scanner := bufio.NewScanner(stream)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	for scanner.Scan() {
		line := scanner.Text()
		if collectorExportFailure(line) {
			cluster.collectorExportFailures = append(cluster.collectorExportFailures, line)
		}
	}
	if err := scanner.Err(); err != nil {
		cluster.collectorLogFailure = "read Collector log stream: " + err.Error()
	}
}

func collectorExportFailure(line string) bool {
	lower := strings.ToLower(line)
	return strings.Contains(lower, "export") && (strings.Contains(lower, "fail") ||
		strings.Contains(lower, "error") || strings.Contains(lower, "retry") || strings.Contains(lower, "drop"))
}

func imageDigestFromID(imageID string) string {
	if index := strings.LastIndex(imageID, "@"); index >= 0 {
		return imageID[index+1:]
	}
	return imageID
}

func verifyCgroupMode(ctx context.Context, cluster *clusterEnvironment, filesystem string) error {
	if cluster.cgroups == "v2" {
		if filesystem != "cgroup2fs" {
			return fmt.Errorf("effective cgroup filesystem is %q, want cgroup2fs", filesystem)
		}
		if _, err := guestRoot(ctx, cluster, "grep -qw memory /sys/fs/cgroup/cgroup.controllers && test -r /sys/fs/cgroup/cgroup.procs"); err != nil {
			return fmt.Errorf("cgroups v2 memory controller is unavailable: %w", err)
		}
		return nil
	}
	if filesystem == "cgroup2fs" {
		return errors.New("effective cgroup filesystem is cgroup2fs, want cgroups v1")
	}
	if _, err := guestRoot(ctx, cluster, "test -f /sys/fs/cgroup/memory/memory.limit_in_bytes"); err != nil {
		return fmt.Errorf("cgroups v1 memory controller is unavailable: %w", err)
	}
	return nil
}

func verifyHostOTLPRoute(ctx context.Context, cluster *clusterEnvironment, port int) error {
	command := fmt.Sprintf("curl --fail --silent --show-error http://host.lima.internal:%d/healthz", port)
	if _, err := guestCommand(ctx, cluster, command); err != nil {
		return fmt.Errorf("host OTLP receiver is not reachable from guest: %w", err)
	}
	return nil
}

func createWorkloadConfig(ctx context.Context, clusters []*clusterEnvironment, classBytes []byte) error {
	for _, cluster := range clusters {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name: "jccf-workload", Namespace: workNamespace,
				Labels: map[string]string{experimentLabel: cluster.runID},
			},
			BinaryData: map[string][]byte{"Wait.class": classBytes},
		}
		_, err := cluster.client.CoreV1().ConfigMaps(workNamespace).Create(ctx, configMap, metav1.CreateOptions{})
		if err != nil {
			return fmt.Errorf("create workload ConfigMap on %s: %w", cluster.name, err)
		}
	}
	return nil
}

func runCommand(ctx context.Context, name string, args ...string) ([]byte, error) {
	command := exec.CommandContext(ctx, name, args...)
	var output bytes.Buffer
	command.Stdout = &output
	command.Stderr = &output
	if err := command.Run(); err != nil {
		return output.Bytes(), fmt.Errorf("%s %s: %w\n%s", name, strings.Join(args, " "), err, output.String())
	}
	return output.Bytes(), nil
}

func guestCommand(ctx context.Context, cluster *clusterEnvironment, command string) ([]byte, error) {
	return runCommand(ctx, "limactl", "shell", cluster.name, "--", "bash", "-lc", command)
}

func guestRoot(ctx context.Context, cluster *clusterEnvironment, command string) ([]byte, error) {
	return guestCommand(ctx, cluster, "sudo bash -lc "+shellQuote(command))
}

func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\\''") + "'"
}

func poll(ctx context.Context, interval, timeout time.Duration, check func() (bool, error)) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ready, err := check()
		if err != nil {
			return err
		}
		if ready {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
	return fmt.Errorf("condition not met within %s", timeout)
}

func waitForPod(ctx context.Context, cluster *clusterEnvironment, name string, requireReady bool, timeout time.Duration) error {
	return poll(ctx, 2*time.Second, timeout, func() (bool, error) {
		pod, err := cluster.client.CoreV1().Pods(workNamespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		if pod.Status.Phase != corev1.PodRunning {
			return false, nil
		}
		if !requireReady {
			return true, nil
		}
		for _, status := range pod.Status.ContainerStatuses {
			if !status.Ready {
				return false, nil
			}
		}
		return len(pod.Status.ContainerStatuses) > 0, nil
	})
}

func createJavaPods(ctx context.Context, cluster *clusterEnvironment, start, end int) error {
	for _, fixture := range javaFixtures[start:end] {
		name := fixtureName(fixture.Major)
		if err := createJavaPod(ctx, cluster, fixture, name, "jccf"); err != nil {
			return fmt.Errorf("create JVM Pod %s on %s: %w", name, cluster.name, err)
		}
	}
	return nil
}

func createJavaPod(ctx context.Context, cluster *clusterEnvironment, fixture javaFixture, name, app string) error {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: workNamespace,
			Labels: map[string]string{
				"app": app, "fixture": fixtureName(fixture.Major), "java-major": strconv.Itoa(fixture.Major),
				experimentLabel: cluster.runID,
			},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{{
				Name: "java", Image: fixture.Image, ImagePullPolicy: corev1.PullNever,
				Command: []string{"/bin/sh", "-c"}, Args: []string{"exec java -cp /opt/jccf Wait"},
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("200m"),
						corev1.ResourceMemory: *resource.NewQuantity(memoryLimit, resource.BinarySI),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("1"),
						corev1.ResourceMemory: *resource.NewQuantity(memoryLimit, resource.BinarySI),
					},
				},
				VolumeMounts: []corev1.VolumeMount{{Name: "workload", MountPath: "/opt/jccf", ReadOnly: true}},
			}},
			Volumes: []corev1.Volume{{
				Name: "workload",
				VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: "jccf-workload"},
					Items:                []corev1.KeyToPath{{Key: "Wait.class", Path: "Wait.class"}},
				}},
			}},
		},
	}
	_, err := cluster.client.CoreV1().Pods(workNamespace).Create(ctx, pod, metav1.CreateOptions{})
	return err
}

func waitForJavaPods(ctx context.Context, cluster *clusterEnvironment, start, end int, timeout time.Duration) error {
	for _, fixture := range javaFixtures[start:end] {
		name := fixtureName(fixture.Major)
		if err := waitForPod(ctx, cluster, name, false, timeout); err != nil {
			return fmt.Errorf("wait for %s on %s: %w", name, cluster.name, err)
		}
		if err := verifyPodImage(ctx, cluster, name, fixture); err != nil {
			return err
		}
	}
	return nil
}

func verifyPodImage(ctx context.Context, cluster *clusterEnvironment, podName string, fixture javaFixture) error {
	pod, err := cluster.client.CoreV1().Pods(workNamespace).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if podImage(pod) != fixture.Image {
		return fmt.Errorf("Pod %s requests image %q, want %q", podName, podImage(pod), fixture.Image)
	}
	if len(pod.Status.ContainerStatuses) != 1 || imageDigestFromID(podImageID(pod)) != cluster.imageIDs[strconv.Itoa(fixture.Major)] {
		return fmt.Errorf("Pod %s image ID does not match the config digest for pinned image %s: %q", podName, fixture.Digest, podImageID(pod))
	}
	if pod.UID == "" {
		return fmt.Errorf("Pod %s has no Kubernetes UID", podName)
	}
	if cluster.podUIDs == nil {
		cluster.podUIDs = make(map[string]string, len(javaFixtures))
	}
	cluster.podUIDs[podName] = string(pod.UID)
	return nil
}

func execInPod(ctx context.Context, cluster *clusterEnvironment, podName string, command ...string) ([]byte, error) {
	// kubectl exec invokes Kubernetes pods/exec in the prepared guest without
	// adding another streaming transport to the E2E harness.
	args := []string{"k3s", "kubectl", "-n", workNamespace, "exec", podName, "-c", "java", "--"}
	args = append(args, command...)
	quoted := make([]string, len(args))
	for index, argument := range args {
		quoted[index] = shellQuote(argument)
	}
	output, err := guestRoot(ctx, cluster, strings.Join(quoted, " "))
	if err != nil {
		return output, fmt.Errorf("Kubernetes pods/exec %s %s: %w", podName, strings.Join(command, " "), err)
	}
	return output, nil
}

func parseJCMDPID(output string) (int, error) {
	for _, line := range strings.Split(output, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || !strings.Contains(strings.Join(fields[1:], " "), "Wait") ||
			strings.Contains(strings.Join(fields[1:], " "), "sun.tools.jcmd.JCmd") {
			continue
		}
		pid, err := strconv.Atoi(fields[0])
		if err == nil && pid > 0 {
			return pid, nil
		}
	}
	return 0, fmt.Errorf("jcmd -l did not report the Wait JVM: %q", strings.TrimSpace(output))
}

func parseVMFlags(output string) (int64, string, []string, error) {
	var maxHeap int64
	var origin string
	var explicit []string
	for _, line := range strings.Split(output, "\n") {
		fields := strings.Fields(line)
		nameIndex := -1
		for index, field := range fields {
			if field == "MaxHeapSize" {
				nameIndex = index
				break
			}
		}
		if nameIndex >= 0 {
			if nameIndex+2 >= len(fields) || (fields[nameIndex+1] != "=" && fields[nameIndex+1] != ":=") {
				return 0, "", nil, fmt.Errorf("malformed MaxHeapSize flag line %q", strings.TrimSpace(line))
			}
			value, err := strconv.ParseInt(fields[nameIndex+2], 10, 64)
			if err != nil || value <= 0 {
				return 0, "", nil, fmt.Errorf("invalid MaxHeapSize value in %q", strings.TrimSpace(line))
			}
			maxHeap = value
			for _, candidate := range []string{"command line", "ergonomic", "environment", "default"} {
				if strings.Contains(line, "{"+candidate+"}") {
					origin = candidate
					break
				}
			}
			if strings.Contains(line, "{command line}") {
				explicit = append(explicit, "-Xmx (MaxHeapSize)")
			}
			continue
		}
		if !strings.Contains(line, "{command line}") {
			continue
		}
		separator := strings.Index(line, ":=")
		if separator < 0 {
			separator = strings.Index(line, "=")
		}
		if separator < 0 {
			continue
		}
		left := strings.Fields(line[:separator])
		if len(left) == 0 {
			continue
		}
		name := strings.TrimSuffix(left[len(left)-1], ":")
		switch {
		case strings.Contains(name, "HeapSize"), strings.Contains(name, "RAM"), name == "UseContainerSupport":
			flagName := "-XX:" + name
			if !containsString(explicit, flagName) {
				explicit = append(explicit, flagName)
			}
		}
	}
	if maxHeap == 0 {
		return 0, "", explicit, errors.New("jcmd output contains no positive MaxHeapSize")
	}
	sort.Strings(explicit)
	return maxHeap, origin, explicit, nil
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func runHeapDiagnostic(ctx context.Context, cluster *clusterEnvironment, fixture javaFixture, podName string, deadline time.Time) reportDiagnostic {
	diagnostic := reportDiagnostic{
		Source: "jcmd VM.flags -all", K3sVersion: cluster.version, Cgroups: cluster.cgroups,
		Architecture: cluster.architecture, ContainerMemoryLimitBytes: memoryLimit,
	}
	fail := func(err error) reportDiagnostic {
		diagnostic.FailureReason = err.Error()
		return diagnostic
	}
	waitTimeout := time.Until(deadline)
	if waitTimeout <= 0 {
		return fail(errors.New("shared diagnostic start deadline expired"))
	}
	if err := waitForPod(ctx, cluster, podName, false, waitTimeout); err != nil {
		return fail(fmt.Errorf("diagnostic Pod did not start: %w", err))
	}
	if err := verifyPodImage(ctx, cluster, podName, fixture); err != nil {
		return fail(err)
	}
	pod, err := cluster.client.CoreV1().Pods(workNamespace).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		return fail(err)
	}
	if len(pod.Spec.Containers) != 1 || pod.Spec.Containers[0].Name != "java" ||
		!equalStrings(pod.Spec.Containers[0].Command, []string{"/bin/sh", "-c"}) ||
		!equalStrings(pod.Spec.Containers[0].Args, []string{"exec java -cp /opt/jccf Wait"}) ||
		len(pod.Spec.Containers[0].Env) != 0 ||
		pod.Spec.Containers[0].Resources.Limits.Memory().Value() != memoryLimit ||
		pod.Spec.Containers[0].Resources.Requests.Memory().Value() != memoryLimit {
		return fail(errors.New("diagnostic Pod does not match the measured image invocation and memory configuration"))
	}
	if len(pod.Status.ContainerStatuses) != 1 || pod.Status.ContainerStatuses[0].State.Running == nil {
		return fail(errors.New("diagnostic JVM is not running"))
	}
	startedAt := pod.Status.ContainerStatuses[0].State.Running.StartedAt.Time
	diagnosticCutoff := predictionSeconds*time.Second - 5*time.Second
	if startedAt.IsZero() || time.Since(startedAt) >= diagnosticCutoff {
		return fail(fmt.Errorf("diagnostic JVM started too late to query safely inside its %d-second no-pressure window", predictionSeconds))
	}
	_, initPID, err := containerPID(ctx, cluster, podName)
	if err != nil {
		return fail(err)
	}
	limit, err := effectiveContainerLimit(ctx, cluster, initPID)
	if err != nil {
		return fail(fmt.Errorf("verify diagnostic cgroup memory limit: %w", err))
	}
	diagnostic.ContainerMemoryLimitBytes = limit
	diagnostic.MatchedConfiguration = cluster.cgroups == "v2" && cluster.architecture == "amd64" &&
		cluster.version == futureK3sVersion && limit == memoryLimit
	if !diagnostic.MatchedConfiguration {
		return fail(fmt.Errorf("diagnostic environment mismatch: cgroups=%s architecture=%s k3s=%s limit=%d",
			cluster.cgroups, cluster.architecture, cluster.version, limit))
	}
	diagnostic.Command = "jcmd -l"
	processes, err := execInPod(ctx, cluster, podName, "jcmd", "-l")
	if err != nil {
		return fail(fmt.Errorf("jcmd is unavailable or could not list JVMs: %w", err))
	}
	pid, err := parseJCMDPID(string(processes))
	if err != nil {
		return fail(err)
	}
	if time.Since(startedAt) >= predictionSeconds*time.Second {
		return fail(errors.New("diagnostic JVM entered its memory-pressure window before VM.flags completed"))
	}
	diagnostic.PID = pid
	diagnostic.Command = fmt.Sprintf("jcmd -l; jcmd %d VM.flags -all", pid)
	flags, err := execInPod(ctx, cluster, podName, "jcmd", strconv.Itoa(pid), "VM.flags", "-all")
	if err != nil {
		return fail(fmt.Errorf("jcmd VM.flags -all failed: %w", err))
	}
	if time.Since(startedAt) >= predictionSeconds*time.Second {
		return fail(errors.New("diagnostic JVM entered its memory-pressure window during VM.flags"))
	}
	maxHeap, origin, explicit, err := parseVMFlags(string(flags))
	if err != nil {
		return fail(fmt.Errorf("parse jcmd VM.flags -all output: %w", err))
	}
	diagnostic.MaxHeapBytes = &maxHeap
	diagnostic.MaxHeapOrigin = origin
	diagnostic.ExplicitHeapFlags = explicit
	diagnostic.Success = true
	return diagnostic
}

func equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

func containerPID(ctx context.Context, cluster *clusterEnvironment, podName string) (string, int, error) {
	pod, err := cluster.client.CoreV1().Pods(workNamespace).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		return "", 0, err
	}
	if len(pod.Status.ContainerStatuses) != 1 || pod.Status.ContainerStatuses[0].ContainerID == "" {
		return "", 0, fmt.Errorf("Pod %s has no active container ID", podName)
	}
	containerID := strings.TrimPrefix(pod.Status.ContainerStatuses[0].ContainerID, "containerd://")
	output, err := guestRoot(ctx, cluster, "k3s crictl inspect "+shellQuote(containerID))
	if err != nil {
		return "", 0, fmt.Errorf("inspect CRI container for %s: %w", podName, err)
	}
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(output, &envelope); err != nil {
		return "", 0, fmt.Errorf("decode CRI inspection for %s: %w", podName, err)
	}
	var info map[string]any
	if err := json.Unmarshal(envelope["info"], &info); err != nil {
		return "", 0, fmt.Errorf("decode CRI process info for %s: %w", podName, err)
	}
	var pid int
	switch value := info["pid"].(type) {
	case float64:
		pid = int(value)
	case string:
		pid, _ = strconv.Atoi(value)
	}
	if pid <= 1 {
		return "", 0, fmt.Errorf("CRI inspection returned invalid init PID %d for %s", pid, podName)
	}
	return containerID, pid, nil
}

func effectiveContainerLimit(ctx context.Context, cluster *clusterEnvironment, pid int) (int64, error) {
	var command string
	if cluster.cgroups == "v2" {
		command = fmt.Sprintf(
			"set -eu\npath=$(awk -F: '$1 == \"0\" && $2 == \"\" { print $3; exit }' /proc/%d/cgroup)\n"+
				"test -n \"$path\"\nvalue=$(cat \"/sys/fs/cgroup/$path/memory.max\")\n"+
				"test \"$value\" != max\nprintf '%%s\\n' \"$value\"",
			pid,
		)
	} else {
		command = fmt.Sprintf(
			"set -eu\npath=$(awk -F: '$2 ~ /(^|,)memory(,|$)/ { print $3; exit }' /proc/%d/cgroup)\n"+
				"test -n \"$path\"\nvalue=$(cat \"/sys/fs/cgroup/memory$path/memory.limit_in_bytes\")\n"+
				"printf '%%s\\n' \"$value\"",
			pid,
		)
	}
	output, err := guestRoot(ctx, cluster, command)
	if err != nil {
		return 0, err
	}
	limit, err := strconv.ParseInt(strings.TrimSpace(string(output)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse cgroup memory limit for PID %d: %w", pid, err)
	}
	if limit != memoryLimit {
		return limit, fmt.Errorf("container PID %d has effective memory limit %d, want %d", pid, limit, memoryLimit)
	}
	return limit, nil
}

func javaProcessPID(ctx context.Context, cluster *clusterEnvironment, initPID int) (int, error) {
	var lines []string
	if cluster.cgroups == "v2" {
		lines = append(lines,
			fmt.Sprintf("path=$(awk -F: '$1 == \"0\" && $2 == \"\" { print $3; exit }' /proc/%d/cgroup)", initPID),
			"test -n \"$path\"",
			"processes=\"/sys/fs/cgroup/$path/cgroup.procs\"",
		)
	} else {
		lines = append(lines,
			fmt.Sprintf("path=$(awk -F: '$2 ~ /(^|,)memory(,|$)/ { print $3; exit }' /proc/%d/cgroup)", initPID),
			"test -n \"$path\"",
			"processes=\"/sys/fs/cgroup/memory$path/cgroup.procs\"",
		)
	}
	lines = append(lines,
		"for pid in $(cat \"$processes\"); do",
		"  executable=$(readlink \"/proc/$pid/exe\" 2>/dev/null || true)",
		"  case \"$executable\" in */java) ;; *) continue;; esac",
		"  printf '%s\\n' \"$pid\"",
		"  exit 0",
		"done",
		"exit 1",
	)
	output, err := guestRoot(ctx, cluster, strings.Join(lines, "\n"))
	if err != nil {
		return 0, err
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(output)))
	if err != nil || pid <= 1 {
		return 0, fmt.Errorf("invalid Java PID %q from container runtime", strings.TrimSpace(string(output)))
	}
	return pid, nil
}

func processStartTime(ctx context.Context, cluster *clusterEnvironment, pid int) (uint64, uint64, error) {
	command := fmt.Sprintf(
		"set -eu\nticks=$(awk '{print $22}' /proc/%d/stat)\nhertz=$(getconf CLK_TCK)\nprintf '%%s %%s\\n' \"$ticks\" \"$hertz\"",
		pid,
	)
	output, err := guestRoot(ctx, cluster, command)
	if err != nil {
		return 0, 0, fmt.Errorf("read process start identity for PID %d: %w", pid, err)
	}
	fields := strings.Fields(string(output))
	if len(fields) != 2 {
		return 0, 0, fmt.Errorf("unexpected process start identity %q", strings.TrimSpace(string(output)))
	}
	ticks, ticksErr := strconv.ParseUint(fields[0], 10, 64)
	hertz, hertzErr := strconv.ParseUint(fields[1], 10, 64)
	if ticksErr != nil || hertzErr != nil || hertz == 0 {
		return 0, 0, fmt.Errorf("invalid process start ticks/hertz %q", strings.TrimSpace(string(output)))
	}
	const nanosecondsPerSecond = uint64(time.Second)
	if ticks > math.MaxUint64/nanosecondsPerSecond {
		return 0, 0, fmt.Errorf("process start ticks overflow nanoseconds: %d", ticks)
	}
	return ticks * nanosecondsPerSecond / hertz, nanosecondsPerSecond/hertz + 1, nil
}

func registerRuntimeIdentities(ctx context.Context, cluster *clusterEnvironment, start, end int) error {
	for _, fixture := range javaFixtures[start:end] {
		name := fixtureName(fixture.Major)
		var container string
		var initPID, javaPID int
		var lastErr error
		err := poll(ctx, time.Second, 30*time.Second, func() (bool, error) {
			var err error
			container, initPID, err = containerPID(ctx, cluster, name)
			if err != nil {
				lastErr = err
				return false, nil
			}
			javaPID, err = javaProcessPID(ctx, cluster, initPID)
			if err != nil {
				lastErr = err
				return false, nil
			}
			return true, nil
		})
		if err != nil {
			return fmt.Errorf("find running JVM for %s on %s: %w (%v)", name, cluster.name, err, lastErr)
		}
		limit, err := effectiveContainerLimit(ctx, cluster, initPID)
		if err != nil {
			return fmt.Errorf("verify real memory limit for %s on %s: %w", name, cluster.name, err)
		}
		startTime, tolerance, err := processStartTime(ctx, cluster, javaPID)
		if err != nil {
			return fmt.Errorf("verify process identity for %s on %s: %w", name, cluster.name, err)
		}
		cluster.containerID[name] = container
		cluster.processID[name] = javaPID
		cluster.processStartTimeNS[name] = startTime
		cluster.processStartToleranceNS[name] = tolerance
		cluster.limits[name] = limit
	}
	return nil
}

func pidFixtureMap(cluster *clusterEnvironment) map[int64]runtimeIdentity {
	fixtures := make(map[int64]runtimeIdentity, len(cluster.processID))
	for name, pid := range cluster.processID {
		fixtures[int64(pid)] = runtimeIdentity{
			Fixture: name, StartTimeNS: cluster.processStartTimeNS[name],
			ToleranceNS: cluster.processStartToleranceNS[name],
		}
	}
	return fixtures
}

func startJCCF(ctx context.Context, cluster *clusterEnvironment) error {
	if err := stopJCCF(ctx, cluster); err != nil {
		return fmt.Errorf("remove a previous JCCF process on %s: %w", cluster.name, err)
	}
	logPath := "/mnt/jccf/" + cluster.name + "-jccf.log"
	pidPath := "/mnt/jccf/" + cluster.name + "-jccf.pid"
	command := strings.Join([]string{
		"set -eu",
		"test -x /mnt/jccf/jccf",
		"test -s /mnt/jccf/fingerprint.o",
		"nohup /mnt/jccf/jccf -object /mnt/jccf/fingerprint.o -otlp-endpoint http://127.0.0.1:4318 -cluster " +
			shellQuote(cluster.name) + " >" + shellQuote(logPath) + " 2>&1 </dev/null &",
		"echo $! >" + shellQuote(pidPath),
		"sleep 1",
		"kill -0 \"$(cat " + shellQuote(pidPath) + ")\"",
	}, "\n")
	if _, err := guestRoot(ctx, cluster, command); err != nil {
		log, _ := jccfLog(ctx, cluster)
		return fmt.Errorf("start Make-built JCCF on %s: %w; log: %s", cluster.name, err, log)
	}
	return nil
}

func stopJCCF(ctx context.Context, cluster *clusterEnvironment) error {
	pidPath := "/mnt/jccf/" + cluster.name + "-jccf.pid"
	lines := []string{
		"set -eu",
		"if test ! -s " + shellQuote(pidPath) + "; then exit 0; fi",
		"pid=$(cat " + shellQuote(pidPath) + ")",
		"case \"$pid\" in ''|*[!0-9]*) rm -f " + shellQuote(pidPath) + "; exit 0;; esac",
		"if test \"$pid\" -le 1; then rm -f " + shellQuote(pidPath) + "; exit 0; fi",
		"process_matches() {",
		"  test -r \"/proc/$pid/cmdline\" || return 1",
		"  test \"$(readlink -f \"/proc/$pid/exe\" 2>/dev/null || true)\" = /mnt/jccf/jccf || return 1",
		"  tr '\\000' ' ' < \"/proc/$pid/cmdline\" | grep -F -- " + shellQuote("-cluster "+cluster.name) + " >/dev/null",
		"}",
		"if ! process_matches; then rm -f " + shellQuote(pidPath) + "; exit 0; fi",
		"kill -TERM \"$pid\" 2>/dev/null || true",
		"for attempt in $(seq 1 20); do",
		"  process_matches || { rm -f " + shellQuote(pidPath) + "; exit 0; }",
		"  sleep 0.25",
		"done",
		"if process_matches; then kill -KILL \"$pid\" 2>/dev/null || true; fi",
		"rm -f " + shellQuote(pidPath),
	}
	if _, err := guestRoot(ctx, cluster, strings.Join(lines, "\n")); err != nil {
		return fmt.Errorf("stop JCCF in %s: %w", cluster.name, err)
	}
	return nil
}

func jccfLog(ctx context.Context, cluster *clusterEnvironment) (string, error) {
	path := "/mnt/jccf/" + cluster.name + "-jccf.log"
	output, err := guestRoot(ctx, cluster, "cat "+shellQuote(path))
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(output)), nil
}

func runPredictionPhase(ctx context.Context, cluster *clusterEnvironment, receiver *otlpReceiver) error {
	if err := startJCCF(ctx, cluster); err != nil {
		return err
	}
	if err := createJavaPods(ctx, cluster, 0, len(javaFixtures)); err != nil {
		return err
	}
	if err := waitForJavaPods(ctx, cluster, 0, len(javaFixtures), 2*time.Minute); err != nil {
		return err
	}
	if err := registerRuntimeIdentities(ctx, cluster, 0, len(javaFixtures)); err != nil {
		return err
	}
	if err := waitForPredictions(ctx, cluster, receiver, 60*time.Second); err != nil {
		log, _ := jccfLog(ctx, cluster)
		return fmt.Errorf("%w; JCCF log: %s", err, log)
	}
	if err := waitForJavaPodsToFinish(ctx, cluster, 3*time.Minute); err != nil {
		return fmt.Errorf("wait for present JVMs to terminate: %w", err)
	}
	return nil
}

func waitForPredictions(ctx context.Context, cluster *clusterEnvironment, receiver *otlpReceiver, timeout time.Duration) error {
	pidMap := pidFixtureMap(cluster)
	err := poll(ctx, 500*time.Millisecond, timeout, func() (bool, error) {
		evidence := podAndPredictionEvidenceFromOTLP(receiver, cluster.name, pidMap, cluster.podUIDs)
		ready := true
		for _, fixture := range javaFixtures {
			name := fixtureName(fixture.Major)
			item := evidence[name]
			if item != nil && item.FingerprintError != nil {
				return false, fmt.Errorf("JCCF fingerprint failed for %s: error code %d", name, item.FingerprintError.ErrorCode)
			}
			if item == nil || item.Finding == nil {
				ready = false
				continue
			}
			if item.Finding.Evidence == "" {
				return false, fmt.Errorf("JCCF finding for %s has no capability evidence", name)
			}
		}
		return ready, nil
	})
	if err != nil {
		return fmt.Errorf("%w; fixture PIDs=%v; %s", err, pidMap, otlpSummary(receiver))
	}
	return nil
}

func majorFromVersion(version string) int {
	version = strings.TrimPrefix(version, "1.")
	major, _ := strconv.Atoi(strings.SplitN(version, ".", 2)[0])
	return major
}

func javaFixtureForMajor(major int) (javaFixture, bool) {
	for _, fixture := range javaFixtures {
		if fixture.Major == major {
			return fixture, true
		}
	}
	return javaFixture{}, false
}

func TestJavaMajorVersionParsing(t *testing.T) {
	for version, want := range map[string]int{
		"1.8.0_292-b10": 8,
		"9.0.4+11":      9,
		"10.0.2+13":     10,
		"16.0.1+9":      16,
	} {
		if got := majorFromVersion(version); got != want {
			t.Errorf("majorFromVersion(%q) = %d, want %d", version, got, want)
		}
	}
}

func TestJavaFixturesPinNineBuildsFromEightThroughSixteen(t *testing.T) {
	if len(javaFixtures) != 9 {
		t.Fatalf("Java fixtures = %d; want nine", len(javaFixtures))
	}
	for index, fixture := range javaFixtures {
		if fixture.Major != index+8 {
			t.Errorf("fixture[%d].Major = %d; want %d", index, fixture.Major, index+8)
		}
		if fixture.Image == "" || !validSHA256Digest(fixture.Digest) {
			t.Errorf("fixture Java %d has incomplete image pin: %+v", fixture.Major, fixture)
		}
	}
	if fixture := javaFixtures[0]; fixture.Image != "docker.io/library/adoptopenjdk:8u292-b10-jdk-hotspot" ||
		fixture.Digest != "sha256:cb26824ba0a8c645ed41295be1dd5039a08aef1bc7b7797fdb6719ca0f40ef8d" {
		t.Errorf("Java 8 fixture pin = %+v; want verified linux/amd64 build", fixture)
	}
}

func TestMemoryCalibrationUsesJavaNine(t *testing.T) {
	fixture, ok := javaFixtureForMajor(9)
	if !ok || fixture.Major != 9 {
		t.Fatalf("Java 9 calibration fixture = %+v, found=%t", fixture, ok)
	}
}

func waitForJavaPodsToFinish(ctx context.Context, cluster *clusterEnvironment, timeout time.Duration) error {
	err := poll(ctx, 2*time.Second, timeout, func() (bool, error) {
		pods, err := cluster.client.CoreV1().Pods(workNamespace).List(ctx, metav1.ListOptions{
			LabelSelector: experimentLabel + "=" + cluster.runID + ",app=jccf",
		})
		if err != nil {
			return false, err
		}
		if len(pods.Items) != len(javaFixtures) {
			return false, nil
		}
		for _, pod := range pods.Items {
			if pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
				return false, nil
			}
		}
		return true, nil
	})
	if err == nil {
		return nil
	}
	pods, listErr := cluster.client.CoreV1().Pods(workNamespace).List(ctx, metav1.ListOptions{
		LabelSelector: experimentLabel + "=" + cluster.runID + ",app=jccf",
	})
	if listErr != nil {
		return fmt.Errorf("%w; list Pod states: %v", err, listErr)
	}
	var states []string
	for _, pod := range pods.Items {
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		state := string(pod.Status.Phase)
		if len(pod.Status.ContainerStatuses) > 0 {
			container := pod.Status.ContainerStatuses[0]
			switch {
			case container.State.Running != nil:
				state += ", container=running"
			case container.State.Waiting != nil:
				state += ", container=" + container.State.Waiting.Reason
			case container.State.Terminated != nil:
				state += fmt.Sprintf(", container=%s/%d", container.State.Terminated.Reason, container.State.Terminated.ExitCode)
			}
			if container.LastTerminationState.Terminated != nil {
				last := container.LastTerminationState.Terminated
				state += fmt.Sprintf(", last=%s/%d", last.Reason, last.ExitCode)
			}
		}
		states = append(states, pod.Name+"="+state)
	}
	return fmt.Errorf("%w; nonterminal Pods: %s", err, strings.Join(states, "; "))
}

func diagnosticPodName(fixture javaFixture) string {
	return "diagnostic-" + fixtureName(fixture.Major)
}

func runHeapDiagnostics(ctx context.Context, cluster *clusterEnvironment) error {
	cluster.diagnostics = make(map[string]reportDiagnostic, len(javaFixtures))
	created := make(map[string]bool, len(javaFixtures))
	deadline := time.Now().Add(predictionSeconds * time.Second)
	for _, fixture := range javaFixtures {
		name := diagnosticPodName(fixture)
		if err := createJavaPod(ctx, cluster, fixture, name, "jccf-diagnostic"); err != nil {
			cluster.diagnostics[fixtureName(fixture.Major)] = reportDiagnostic{
				Source: "jcmd VM.flags -all", K3sVersion: cluster.version, Cgroups: cluster.cgroups,
				Architecture: cluster.architecture, ContainerMemoryLimitBytes: memoryLimit,
				FailureReason: "create isolated diagnostic Pod: " + err.Error(),
			}
			continue
		}
		created[name] = true
	}
	for _, fixture := range javaFixtures {
		name := diagnosticPodName(fixture)
		if !created[name] {
			continue
		}
		cluster.diagnostics[fixtureName(fixture.Major)] = runHeapDiagnostic(ctx, cluster, fixture, name, deadline)
	}
	selector := experimentLabel + "=" + cluster.runID + ",app=jccf-diagnostic"
	if err := cluster.client.CoreV1().Pods(workNamespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{LabelSelector: selector}); err != nil {
		return fmt.Errorf("delete isolated heap diagnostic Pods: %w", err)
	}
	if err := poll(ctx, time.Second, 30*time.Second, func() (bool, error) {
		pods, err := cluster.client.CoreV1().Pods(workNamespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
		return len(pods.Items) == 0, err
	}); err != nil {
		return fmt.Errorf("wait for isolated heap diagnostic Pods to be removed: %w", err)
	}
	return nil
}

func runObservationPhase(ctx context.Context, cluster *clusterEnvironment, receiver *otlpReceiver) error {
	if cluster.observationStartUnixNano == 0 {
		cluster.observationStartUnixNano = time.Now().UTC().UnixNano()
	}
	if err := runHeapDiagnostics(ctx, cluster); err != nil {
		return fmt.Errorf("isolated jcmd diagnostics: %w", err)
	}
	calibrations := make([]samplingCalibration, 0, len(samplingCandidates))
	baselineInterval := time.Second
	currentInterval := time.Duration(cluster.samplingIntervalMS) * time.Millisecond
	baselineConfig := samplingCollectorConfigPath(*stateDir, baselineInterval)
	if currentInterval != baselineInterval {
		if err := replaceCollectorConfig(ctx, cluster, baselineConfig); err != nil {
			return fmt.Errorf("apply 1-second calibration baseline: %w", err)
		}
	}
	currentInterval = baselineInterval
	baseline, baselineErr := runMemoryCalibration(ctx, cluster, receiver, int(baselineInterval/time.Millisecond))
	if baselineErr != nil {
		baseline.FailureReason = baselineErr.Error()
	}
	applyCalibrationResourceBaseline(&baseline, baseline)
	calibrations = append(calibrations, baseline)
	for _, candidate := range samplingCandidates {
		if candidate == baselineInterval {
			continue
		}
		config := samplingCollectorConfigPath(*stateDir, candidate)
		if err := replaceCollectorConfig(ctx, cluster, config); err != nil {
			calibrations = append(calibrations, samplingCalibration{
				CollectionIntervalMS: int(candidate / time.Millisecond),
				FailureReason:        "apply prepared Collector configuration: " + err.Error(),
			})
			break
		}
		currentInterval = candidate
		intervalMS := int(candidate / time.Millisecond)
		calibration, calibrationErr := runMemoryCalibration(ctx, cluster, receiver, intervalMS)
		if calibrationErr != nil {
			calibration.FailureReason = calibrationErr.Error()
		}
		applyCalibrationResourceBaseline(&calibration, baseline)
		calibrations = append(calibrations, calibration)
		if !calibrationCanRun(calibration) {
			continue
		}
		// Candidates are tried from fastest to slowest. The first stable
		// candidate is the fastest usable fallback. Only 16 ms can reach the
		// 60 Hz target, so no slower trial can improve a successful target run.
		break
	}
	sort.Slice(calibrations, func(i, j int) bool {
		return calibrations[i].CollectionIntervalMS < calibrations[j].CollectionIntervalMS
	})
	evaluation := chooseSamplingInterval(calibrations)
	cluster.samplingEvaluation = &evaluation
	cluster.samplingIntervalMS = evaluation.SelectedInterval
	cluster.coverageIntervalMS = calibrationCoverageIntervalMS(evaluation)
	selectedDuration := time.Duration(evaluation.SelectedInterval) * time.Millisecond
	if currentInterval != selectedDuration {
		if err := replaceCollectorConfig(ctx, cluster, samplingCollectorConfigPath(*stateDir, selectedDuration)); err != nil {
			return fmt.Errorf("apply selected %s Collector configuration: %w", selectedDuration, err)
		}
	}
	cluster.measurementClockStart = captureGuestClock(ctx, cluster, cluster.hostRunStarted)
	if cluster.measurementClockStart.VMAvailable {
		cluster.collectorLogSince = time.Unix(0, cluster.measurementClockStart.GuestWallUnixNS)
	}
	if count, err := currentCollectorRestartCount(ctx, cluster); err == nil {
		cluster.collectorRestartsAtMeasurementStart = count
	} else {
		cluster.collectorRestartsAtMeasurementStart = -1
	}
	collectorPod, err := cluster.client.CoreV1().Pods(workNamespace).Get(ctx, collectorPodName, metav1.GetOptions{})
	if err != nil {
		cluster.collectorLogFailure = "read Collector Pod before measurement: " + err.Error()
	} else {
		cluster.collectorPodUID = string(collectorPod.UID)
	}
	defer func() {
		diagnosticCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cluster.measurementClockEnd = captureGuestClock(diagnosticCtx, cluster, cluster.hostRunStarted)
		if count, err := currentCollectorRestartCount(diagnosticCtx, cluster); err == nil {
			cluster.collectorRestartsAtMeasurementEnd = count
		} else {
			cluster.collectorRestartsAtMeasurementEnd = -1
		}
		collectCollectorExportFailures(diagnosticCtx, cluster)
	}()
	cluster.observationStartUnixNano = time.Now().UTC().UnixNano()
	if err := createJavaPods(ctx, cluster, 0, len(javaFixtures)); err != nil {
		return err
	}
	if err := waitForJavaPods(ctx, cluster, 0, len(javaFixtures), 2*time.Minute); err != nil {
		return err
	}
	if err := registerRuntimeIdentities(ctx, cluster, 0, len(javaFixtures)); err != nil {
		return err
	}
	if err := waitForJavaPodsToFinish(ctx, cluster, 8*time.Minute); err != nil {
		return fmt.Errorf("wait for future JVMs to terminate: %w", err)
	}
	if err := waitForFutureEvidence(ctx, cluster, receiver, 30*time.Second); err != nil {
		return err
	}
	return nil
}

type kubeletSummaryResponse struct {
	Pods []struct {
		PodRef struct {
			Name string `json:"name"`
			UID  string `json:"uid"`
		} `json:"podRef"`
		Containers []struct {
			Name   string `json:"name"`
			Memory *struct {
				Time            string `json:"time"`
				UsageBytes      uint64 `json:"usageBytes"`
				WorkingSetBytes uint64 `json:"workingSetBytes"`
			} `json:"memory"`
		} `json:"containers"`
	} `json:"pods"`
}

func readKubeletSummary(ctx context.Context, cluster *clusterEnvironment, podName, podUID string) ([]kubeletCalibrationPoint, error) {
	response, err := cluster.client.CoreV1().RESTClient().Get().
		Resource("nodes").Name(cluster.name).SubResource("proxy").Suffix("stats/summary").Do(ctx).Raw()
	if err != nil {
		return nil, fmt.Errorf("request Kubelet /stats/summary: %w", err)
	}
	var summary kubeletSummaryResponse
	if err := json.Unmarshal(response, &summary); err != nil {
		return nil, fmt.Errorf("decode Kubelet /stats/summary: %w", err)
	}
	var points []kubeletCalibrationPoint
	for _, pod := range summary.Pods {
		if pod.PodRef.Name != podName || pod.PodRef.UID != podUID {
			continue
		}
		for _, container := range pod.Containers {
			if container.Name != workloadContainerName || container.Memory == nil {
				continue
			}
			timestamp, err := time.Parse(time.RFC3339Nano, container.Memory.Time)
			if err != nil {
				return points, fmt.Errorf("parse Kubelet memory timestamp %q: %w", container.Memory.Time, err)
			}
			points = append(points, kubeletCalibrationPoint{
				TimestampUnixNS: timestamp.UnixNano(), UsageBytes: container.Memory.UsageBytes,
				WorkingSetBytes: container.Memory.WorkingSetBytes,
			})
		}
	}
	return points, nil
}

var prometheusLabelPattern = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"])*)"`)

func readCadvisorWorkingSet(ctx context.Context, cluster *clusterEnvironment, podName, containerID string) ([]cadvisorCalibrationPoint, error) {
	body, err := cluster.client.CoreV1().RESTClient().Get().
		Resource("nodes").Name(cluster.name).SubResource("proxy").Suffix("metrics/cadvisor").Do(ctx).Raw()
	if err != nil {
		return nil, fmt.Errorf("request Kubelet /metrics/cadvisor: %w", err)
	}
	return parseCadvisorWorkingSet(body, time.Now().UTC().UnixNano(), podName, containerID)
}

func parseCadvisorWorkingSet(body []byte, received int64, podName, expectedContainerID string) ([]cadvisorCalibrationPoint, error) {
	var points []cadvisorCalibrationPoint
	scanner := bufio.NewScanner(bytes.NewReader(body))
	scanner.Buffer(make([]byte, 4096), 16<<20)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "container_memory_working_set_bytes{") {
			continue
		}
		open := strings.IndexByte(line, '{')
		close := strings.IndexByte(line[open+1:], '}')
		if open < 0 || close < 0 {
			continue
		}
		close += open + 1
		labels := make(map[string]string)
		for _, match := range prometheusLabelPattern.FindAllStringSubmatch(line[open+1:close], -1) {
			value, unquoteErr := strconv.Unquote(`"` + match[2] + `"`)
			if unquoteErr == nil {
				labels[match[1]] = value
			}
		}
		podLabel := labels["pod"]
		if podLabel == "" {
			podLabel = labels["pod_name"]
		}
		containerLabel := labels["container"]
		if containerLabel == "" {
			containerLabel = labels["container_name"]
		}
		containerMatches := containerLabel == workloadContainerName || cadvisorContainerIDMatches(labels, expectedContainerID)
		if podLabel != podName || !containerMatches ||
			(labels["namespace"] != "" && labels["namespace"] != workNamespace) {
			continue
		}
		fields := strings.Fields(line[close+1:])
		if len(fields) == 0 {
			continue
		}
		parsedValue, parseErr := strconv.ParseFloat(fields[0], 64)
		if parseErr != nil || math.IsNaN(parsedValue) || math.IsInf(parsedValue, 0) ||
			parsedValue < 0 || parsedValue >= float64(math.MaxInt64) {
			continue
		}
		value := int64(math.Round(parsedValue))
		point := cadvisorCalibrationPoint{
			HostReceivedUnixNS: received, PodName: podLabel,
			ContainerName: containerLabel, ContainerID: expectedContainerID, WorkingSetBytes: value,
		}
		if len(fields) > 1 {
			if timestampMS, timestampErr := strconv.ParseInt(fields[1], 10, 64); timestampErr == nil &&
				timestampMS > 0 && timestampMS <= math.MaxInt64/int64(time.Millisecond) {
				point.SourceTimestampNS = timestampMS * int64(time.Millisecond)
				point.SourceTimestampSet = true
			}
		}
		points = append(points, point)
	}
	if err := scanner.Err(); err != nil {
		return points, fmt.Errorf("read Kubelet /metrics/cadvisor response: %w", err)
	}
	return points, nil
}

func cadvisorContainerIDMatches(labels map[string]string, expectedContainerID string) bool {
	expected := normalizeContainerID(expectedContainerID)
	if expected == "" {
		return false
	}
	if labels["name"] == expected {
		return true
	}
	return strings.Contains(labels["id"], "cri-containerd-"+expected+".scope")
}

func calibrationResourceSnapshot(ctx context.Context, cluster *clusterEnvironment) (calibrationProcessSnapshot, error) {
	_, collectorPID, err := containerPID(ctx, cluster, collectorPodName)
	if err != nil {
		return calibrationProcessSnapshot{}, fmt.Errorf("resolve Collector process for resource measurement: %w", err)
	}
	command := fmt.Sprintf("set -eu\nk3s_pid=$(systemctl show k3s --property=MainPID --value)\ncollector_pid=%d\n", collectorPID) +
		"ticks=$(getconf CLK_TCK)\n" +
		"read_process() { pid=\"$1\"; test -r /proc/$pid/stat -a -r /proc/$pid/status; cpu=$(awk '{sub(/^.*\\) /, \"\"); print $12+$13}' /proc/$pid/stat); rss=$(awk '/^VmRSS:/ {print $2*1024}' /proc/$pid/status); printf '%s %s\\n' \"$cpu\" \"$rss\"; }\n" +
		"printf '%s\\n' \"$ticks\"; read_process \"$k3s_pid\"; read_process \"$collector_pid\""
	output, err := guestRoot(ctx, cluster, command)
	if err != nil {
		return calibrationProcessSnapshot{}, err
	}
	lines := strings.Fields(string(output))
	if len(lines) != 5 {
		return calibrationProcessSnapshot{}, fmt.Errorf("unexpected process resource snapshot %q", strings.TrimSpace(string(output)))
	}
	values := make([]int64, len(lines))
	for index, field := range lines {
		values[index], err = strconv.ParseInt(field, 10, 64)
		if err != nil {
			return calibrationProcessSnapshot{}, fmt.Errorf("parse process resource snapshot field %q: %w", field, err)
		}
	}
	return calibrationProcessSnapshot{
		TicksPerSecond: values[0], KubeletCPUTicks: values[1], KubeletRSSBytes: values[2],
		CollectorCPUTicks: values[3], CollectorRSSBytes: values[4],
	}, nil
}

func calculateCalibrationResourceUsage(start, end calibrationProcessSnapshot, duration time.Duration) calibrationResourceUsage {
	usage := calibrationResourceUsage{
		DurationMS: duration.Milliseconds(), MaxAdditionalCPUPercent: 50,
		KubeletRSSBytes:   end.KubeletRSSBytes,
		CollectorRSSBytes: end.CollectorRSSBytes,
	}
	if duration <= 0 || start.TicksPerSecond <= 0 || end.TicksPerSecond != start.TicksPerSecond {
		return usage
	}
	seconds := duration.Seconds()
	usage.KubeletCPUPercent = float64(end.KubeletCPUTicks-start.KubeletCPUTicks) / float64(start.TicksPerSecond) / seconds * 100
	usage.CollectorCPUPercent = float64(end.CollectorCPUTicks-start.CollectorCPUTicks) / float64(start.TicksPerSecond) / seconds * 100
	return usage
}

func applyCalibrationResourceBaseline(candidate *samplingCalibration, baseline samplingCalibration) {
	usage := &candidate.ResourceOverhead
	if usage.DurationMS <= 0 || baseline.ResourceOverhead.DurationMS <= 0 {
		usage.Acceptable = false
		return
	}
	usage.ReferenceIntervalMS = baseline.CollectionIntervalMS
	usage.ReferenceKubeletCPUPercent = baseline.ResourceOverhead.KubeletCPUPercent
	usage.ReferenceCollectorCPUPercent = baseline.ResourceOverhead.CollectorCPUPercent
	usage.ReferenceKubeletRSSBytes = baseline.ResourceOverhead.KubeletRSSBytes
	usage.ReferenceCollectorRSSBytes = baseline.ResourceOverhead.CollectorRSSBytes
	usage.AdditionalKubeletCPUPercent = math.Max(0, usage.KubeletCPUPercent-usage.ReferenceKubeletCPUPercent)
	usage.AdditionalCollectorCPUPercent = math.Max(0, usage.CollectorCPUPercent-usage.ReferenceCollectorCPUPercent)
	usage.AdditionalCPUPercent = usage.AdditionalKubeletCPUPercent + usage.AdditionalCollectorCPUPercent
	usage.AdditionalKubeletRSSBytes = positiveInt64Delta(usage.KubeletRSSBytes, usage.ReferenceKubeletRSSBytes)
	usage.AdditionalCollectorRSSBytes = positiveInt64Delta(usage.CollectorRSSBytes, usage.ReferenceCollectorRSSBytes)
	usage.Acceptable = usage.AdditionalCPUPercent <= usage.MaxAdditionalCPUPercent
}

func positiveInt64Delta(value, baseline int64) int64 {
	if value <= baseline {
		return 0
	}
	return value - baseline
}

func calibrationCollectorExportFailureCount(ctx context.Context, cluster *clusterEnvironment, since time.Time) (int, error) {
	if since.IsZero() {
		return 0, errors.New("calibration start time is unavailable")
	}
	options := &corev1.PodLogOptions{Container: "collector", SinceTime: &metav1.Time{Time: since}}
	stream, err := cluster.client.CoreV1().Pods(workNamespace).GetLogs(collectorPodName, options).Stream(ctx)
	if err != nil {
		return 0, fmt.Errorf("read Collector calibration logs: %w", err)
	}
	defer stream.Close()
	scanner := bufio.NewScanner(stream)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	count := 0
	for scanner.Scan() {
		if collectorExportFailure(scanner.Text()) {
			count++
		}
	}
	if err := scanner.Err(); err != nil {
		return count, err
	}
	return count, nil
}

func updateCalibrationRates(calibration *samplingCalibration) {
	kubeletTimes := make([]int64, 0, len(calibration.KubeletSamples))
	for _, sample := range calibration.KubeletSamples {
		kubeletTimes = append(kubeletTimes, sample.TimestampUnixNS)
	}
	calibration.DistinctKubeletSourceTimes = distinctTimestamps(kubeletTimes)
	kubeletValues := make([]int64, 0, len(calibration.KubeletSamples))
	for _, sample := range calibration.KubeletSamples {
		kubeletValues = append(kubeletValues, int64(sample.WorkingSetBytes))
	}
	calibration.DistinctKubeletValues = calibrationDistinct(kubeletValues)
	cadvisorTimes := make([]int64, 0, len(calibration.CadvisorSamples))
	for _, sample := range calibration.CadvisorSamples {
		if sample.SourceTimestampSet {
			cadvisorTimes = append(cadvisorTimes, sample.SourceTimestampNS)
		}
	}
	calibration.DistinctCadvisorSourceTimes = distinctTimestamps(cadvisorTimes)
	cadvisorValues := make([]int64, 0, len(calibration.CadvisorSamples))
	for _, sample := range calibration.CadvisorSamples {
		cadvisorValues = append(cadvisorValues, sample.WorkingSetBytes)
	}
	calibration.DistinctCadvisorValues = calibrationDistinct(cadvisorValues)
	calibration.DistinctOTLPValues = distinctInt64ValuesOTLP(calibration.OTLPSamples)
	calibration.KubeletSourceFrequencyHz = frequencyFromTimestamps(kubeletTimes)
	calibration.CadvisorSourceFrequencyHz = frequencyFromTimestamps(cadvisorTimes)
	if len(cadvisorTimes) == 0 {
		// Kubelet /stats/summary timestamps are the fallback when cAdvisor does
		// not expose source timestamps. Host scrape and Collector timestamps do
		// not count as source freshness.
		calibration.EffectiveSourceFrequencyHz = calibration.KubeletSourceFrequencyHz
		calibration.CadvisorSourceFreshness = "unknown: /metrics/cadvisor exposed no source timestamps; using Kubelet /stats/summary source timestamps"
	} else {
		calibration.EffectiveSourceFrequencyHz = calibration.CadvisorSourceFrequencyHz
		calibration.CadvisorSourceFreshness = "measured from explicit Prometheus sample timestamps; Collector timestamps excluded"
	}
	arrivals := make([]int64, 0, len(calibration.OTLPSamples))
	for _, sample := range calibration.OTLPSamples {
		arrivals = append(arrivals, sample.HostReceivedNS)
	}
	calibration.OTLPDeliveryFrequencyHz = frequencyFromTimestamps(arrivals)
}

func distinctTimestamps(values []int64) int {
	seen := make(map[int64]struct{}, len(values))
	for _, value := range values {
		if value > 0 {
			seen[value] = struct{}{}
		}
	}
	return len(seen)
}

func frequencyFromTimestamps(values []int64) float64 {
	seen := make(map[int64]struct{}, len(values))
	unique := make([]int64, 0, len(values))
	for _, value := range values {
		if value <= 0 {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		unique = append(unique, value)
	}
	if len(unique) < 2 {
		return 0
	}
	sort.Slice(unique, func(i, j int) bool { return unique[i] < unique[j] })
	span := unique[len(unique)-1] - unique[0]
	if span <= 0 {
		return 0
	}
	return float64(len(unique)-1) / (float64(span) / float64(time.Second))
}

func distinctInt64ValuesOTLP(samples []otlpCalibrationPoint) int {
	values := make(map[int64]struct{}, len(samples))
	for _, sample := range samples {
		values[sample.WorkingSetBytes] = struct{}{}
	}
	return len(values)
}

func podObservationFromAPI(pod *corev1.Pod) podObservation {
	if pod == nil {
		return podObservation{}
	}
	observation := podObservation{UID: string(pod.UID), Phase: string(pod.Status.Phase)}
	if pod.Status.StartTime != nil {
		observation.ContainerStartNS = pod.Status.StartTime.UnixNano()
	}
	for _, status := range pod.Status.ContainerStatuses {
		observation.RestartCount += status.RestartCount
		if running := status.State.Running; running != nil && !running.StartedAt.IsZero() {
			observation.ContainerStartNS = running.StartedAt.UnixNano()
		}
		terminated := status.State.Terminated
		if terminated == nil {
			terminated = status.LastTerminationState.Terminated
		}
		if terminated == nil {
			continue
		}
		if !terminated.StartedAt.IsZero() {
			observation.ContainerStartNS = terminated.StartedAt.UnixNano()
		}
		observation.TerminationReason = terminated.Reason
		observation.TerminationUnixNS = terminated.FinishedAt.UnixNano()
		exitCode := terminated.ExitCode
		observation.ExitCode = &exitCode
		oomKilled := terminated.Reason == "OOMKilled"
		observation.OOMKilled = &oomKilled
	}
	return observation
}

func runMemoryCalibration(ctx context.Context, cluster *clusterEnvironment, receiver *otlpReceiver, intervalMS int) (calibration samplingCalibration, resultErr error) {
	fixture, ok := javaFixtureForMajor(9)
	if !ok {
		return calibration, errors.New("Java 9 calibration fixture is missing")
	}
	name := fmt.Sprintf("calibration-java-%d-%dms", fixture.Major, intervalMS)
	calibration = samplingCalibration{
		CollectionIntervalMS: intervalMS, PodName: name, Image: fixture.Image, ImageDigest: fixture.Digest,
		MemoryLimitBytes: memoryLimit, KernelSamples: make([]calibrationPoint, 0),
		KubeletSamples: make([]kubeletCalibrationPoint, 0), CadvisorSamples: make([]cadvisorCalibrationPoint, 0),
		OTLPSamples: make([]otlpCalibrationPoint, 0),
	}
	collectorStart, err := currentCollectorRestartCount(ctx, cluster)
	if err != nil {
		return calibration, fmt.Errorf("read Collector restart count: %w", err)
	}
	if err := createJavaPod(ctx, cluster, fixture, name, "jccf-calibration"); err != nil {
		return calibration, fmt.Errorf("create calibration Pod %s: %w", name, err)
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := deleteCalibrationPod(cleanupCtx, cluster, name); err != nil {
			calibration.FailureReason = strings.TrimSpace(calibration.FailureReason + "; cleanup: " + err.Error())
			if resultErr == nil {
				resultErr = fmt.Errorf("delete calibration Pod %s: %w", name, err)
			} else {
				resultErr = fmt.Errorf("%w; delete calibration Pod %s: %v", resultErr, name, err)
			}
		}
	}()
	if err := waitForPod(ctx, cluster, name, true, 2*time.Minute); err != nil {
		return calibration, fmt.Errorf("wait for calibration Pod %s: %w", name, err)
	}
	if err := verifyPodImage(ctx, cluster, name, fixture); err != nil {
		return calibration, err
	}
	calibration.PodUID = cluster.podUIDs[name]
	containerID, pid, err := containerPID(ctx, cluster, name)
	if err != nil {
		return calibration, fmt.Errorf("resolve calibration container process: %w", err)
	}
	if _, err := effectiveContainerLimit(ctx, cluster, pid); err != nil {
		return calibration, fmt.Errorf("verify calibration memory limit: %w", err)
	}
	cgroupDir, err := cgroupV2MemoryDirectory(ctx, cluster, pid)
	if err != nil {
		calibration.KernelSamplingError = err.Error()
	}
	outputPath := filepath.Join(*stateDir, fmt.Sprintf("calibration-%dms.tsv", intervalMS))
	guestOutputPath := "/mnt/jccf/" + filepath.Base(outputPath)
	samplerPID := 0
	if err == nil {
		// The existing shell sampler is only a low-rate cgroup reference; the
		// candidate cadence is exercised by Kubelet and the Collector.
		samplerPID, err = startCgroupMemorySampler(ctx, cluster, pid, cgroupDir, guestOutputPath, 1000)
		if err != nil {
			calibration.KernelSamplingError = err.Error()
		}
	}

	measurementCtx, cancel := context.WithTimeout(ctx, 150*time.Second)
	defer cancel()
	calibrationStarted := time.Now()
	resourceStart, resourceStartErr := calibrationResourceSnapshot(measurementCtx, cluster)
	if resourceStartErr != nil {
		calibration.ResourceOverheadError = resourceStartErr.Error()
	}
	interval := time.Duration(intervalMS) * time.Millisecond
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	nextKubeletScrape := time.Time{}
	nextPodPoll := time.Time{}
	nextCadvisorScrape := time.Time{}
	for {
		now := time.Now()
		// Kubelet /stats/summary timestamps change at about 1 Hz. Polling this
		// diagnostic endpoint at the Collector's 16 ms candidate interval added
		// load without revealing fresher source samples.
		if nextKubeletScrape.IsZero() || !now.Before(nextKubeletScrape) {
			points, summaryErr := readKubeletSummary(measurementCtx, cluster, name, calibration.PodUID)
			if summaryErr != nil {
				calibration.KubeletScrapeErrors++
				if len(calibration.KubeletSamplingErrors) < 5 {
					calibration.KubeletSamplingErrors = append(calibration.KubeletSamplingErrors, summaryErr.Error())
				}
			} else {
				calibration.KubeletSamples = append(calibration.KubeletSamples, points...)
				if len(points) == 0 {
					calibration.KubeletMissingSamples++
				}
			}
			nextKubeletScrape = now.Add(time.Second)
		}
		// cAdvisor is sampled at a bounded 10 Hz for an independent source
		// cross-check. Source freshness comes from its explicit Prometheus
		// timestamps, not the host-side scrape time.
		if nextCadvisorScrape.IsZero() || !now.Before(nextCadvisorScrape) {
			cadvisor, cadvisorErr := readCadvisorWorkingSet(measurementCtx, cluster, name, containerID)
			if cadvisorErr != nil {
				calibration.CadvisorScrapeErrors++
			} else if len(cadvisor) == 0 {
				calibration.CadvisorMissingSamples++
			} else {
				calibration.CadvisorSamples = append(calibration.CadvisorSamples, cadvisor...)
			}
			nextCadvisorScrape = now.Add(100 * time.Millisecond)
		}
		if nextPodPoll.IsZero() || !now.Before(nextPodPoll) {
			pod, getErr := cluster.client.CoreV1().Pods(workNamespace).Get(measurementCtx, name, metav1.GetOptions{})
			if getErr != nil {
				return calibration, fmt.Errorf("get calibration Pod %s: %w", name, getErr)
			}
			observation := podObservationFromAPI(pod)
			if observation.ContainerStartNS != 0 {
				calibration.ContainerStartUnixNS = observation.ContainerStartNS
			}
			if observation.TerminationUnixNS != 0 {
				calibration.TerminationUnixNS = observation.TerminationUnixNS
				calibration.TerminationReason = observation.TerminationReason
				break
			}
			if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
				calibration.TerminationReason = string(pod.Status.Phase)
				break
			}
			nextPodPoll = now.Add(time.Second)
		}
		select {
		case <-measurementCtx.Done():
			return calibration, fmt.Errorf("calibration Pod did not terminate within 150 seconds: %w", measurementCtx.Err())
		case <-ticker.C:
		}
	}
	if samplerPID > 0 {
		command := fmt.Sprintf("if kill -0 %d 2>/dev/null; then kill %d; fi", samplerPID, samplerPID)
		if _, err := guestRoot(context.Background(), cluster, command); err != nil {
			calibration.KernelSamplingError = strings.TrimSpace(calibration.KernelSamplingError + "; stop sampler: " + err.Error())
		}
		data, readErr := os.ReadFile(outputPath)
		if readErr != nil {
			calibration.KernelSamplingError = strings.TrimSpace(calibration.KernelSamplingError + "; read kernel samples: " + readErr.Error())
		} else {
			calibration.KernelSamples = parseCgroupMemorySamples(data)
		}
	}
	if err := waitForCalibrationOTLP(ctx, receiver, name, calibration.PodUID, 15*time.Second); err != nil {
		calibration.KubeletSamplingErrors = append(calibration.KubeletSamplingErrors, "OTLP calibration points not received before export timeout: "+err.Error())
	}
	calibration.OTLPSamples = calibrationOTLPSamples(
		receiver.metricIngestionSnapshot(), cluster.name, name, calibration.PodUID, containerID, cluster.runID,
	)
	if resourceStartErr == nil {
		resourceEnd, resourceEndErr := calibrationResourceSnapshot(ctx, cluster)
		if resourceEndErr != nil {
			calibration.ResourceOverheadError = resourceEndErr.Error()
		} else {
			calibration.ResourceOverhead = calculateCalibrationResourceUsage(resourceStart, resourceEnd, time.Since(calibrationStarted))
		}
	}
	calibration.CollectorExportFailures, err = calibrationCollectorExportFailureCount(ctx, cluster, calibrationStarted)
	if err != nil {
		calibration.CollectorLogError = err.Error()
	}
	if collectorEnd, err := currentCollectorRestartCount(ctx, cluster); err == nil {
		calibration.CollectorRestarts = collectorEnd - collectorStart
	} else {
		calibration.CollectorRestarts = -1
		calibration.KubeletSamplingErrors = append(calibration.KubeletSamplingErrors, "Collector restart count unavailable: "+err.Error())
	}
	filterCalibrationLifetime(&calibration)
	updateCalibrationRates(&calibration)
	calibration.SourceAssessment = assessCalibrationSources(calibration)
	return calibration, nil
}

func filterCalibrationLifetime(calibration *samplingCalibration) {
	if calibration.ContainerStartUnixNS <= 0 || calibration.TerminationUnixNS <= calibration.ContainerStartUnixNS {
		calibration.FailureReason = strings.TrimSpace(calibration.FailureReason + "; calibration container lifetime timestamps are unavailable")
		return
	}
	keep := func(timestamp int64) bool {
		return timestamp >= calibration.ContainerStartUnixNS && timestamp < calibration.TerminationUnixNS
	}
	kernel := calibration.KernelSamples[:0]
	for _, sample := range calibration.KernelSamples {
		if keep(sample.TimestampUnixNS) {
			kernel = append(kernel, sample)
		} else {
			calibration.KernelSamplesOutsideLifetime++
		}
	}
	calibration.KernelSamples = kernel
	kubelet := calibration.KubeletSamples[:0]
	for _, sample := range calibration.KubeletSamples {
		if keep(sample.TimestampUnixNS) {
			kubelet = append(kubelet, sample)
		} else {
			calibration.KubeletSamplesOutsideLifetime++
		}
	}
	calibration.KubeletSamples = kubelet
	otlp := calibration.OTLPSamples[:0]
	for _, sample := range calibration.OTLPSamples {
		if keep(sample.TimestampUnixNS) {
			otlp = append(otlp, sample)
		} else {
			calibration.OTLPSamplesOutsideLifetime++
		}
	}
	calibration.OTLPSamples = otlp
}

func cgroupV2MemoryDirectory(ctx context.Context, cluster *clusterEnvironment, pid int) (string, error) {
	command := fmt.Sprintf(
		"set -eu\npath=$(awk -F: '$1 == \"0\" && $2 == \"\" { print $3; exit }' /proc/%d/cgroup)\n"+
			"test -n \"$path\"\ndir=\"/sys/fs/cgroup$path\"\n"+
			"test -r \"$dir/memory.current\"\nprintf '%%s\\n' \"$dir\"",
		pid,
	)
	output, err := guestRoot(ctx, cluster, command)
	if err != nil {
		return "", fmt.Errorf("find cgroups v2 memory files for PID %d: %w", pid, err)
	}
	return strings.TrimSpace(string(output)), nil
}

func startCgroupMemorySampler(ctx context.Context, cluster *clusterEnvironment, pid int, cgroupDir, outputPath string, intervalMS int) (int, error) {
	interval := strconv.FormatFloat(float64(intervalMS)/1000, 'f', -1, 64)
	script := "pid=\"$1\"; dir=\"$2\"; output=\"$3\"; interval=\"$4\"\n" +
		"while test -r \"/proc/$pid/cgroup\" && test -r \"$dir/memory.current\"; do\n" +
		"  now=$(date -u +%s%N)\n" +
		"  uptime=$(awk '{print $1}' /proc/uptime)\n" +
		"  current=$(cat \"$dir/memory.current\")\n" +
		"  stat=$(awk '{ printf \"%s=%s,\", $1, $2 }' \"$dir/memory.stat\")\n" +
		"  events=$(awk '{ printf \"%s=%s,\", $1, $2 }' \"$dir/memory.events.local\")\n" +
		"  printf '%s\\t%s\\t%s\\t%s\\t%s\\n' \"$now\" \"$uptime\" \"$current\" \"$stat\" \"$events\" >> \"$output\"\n" +
		"  sleep \"$interval\"\n" +
		"done"
	command := "set -eu\nnohup bash -c " + shellQuote(script) + " _ " +
		shellQuote(strconv.Itoa(pid)) + " " + shellQuote(cgroupDir) + " " +
		shellQuote(outputPath) + " " + shellQuote(interval) + " >/dev/null 2>&1 </dev/null &\nprintf '%s\\n' \"$!\""
	output, err := guestRoot(ctx, cluster, command)
	if err != nil {
		return 0, fmt.Errorf("start cgroups v2 sample loop: %w", err)
	}
	samplerPID, err := strconv.Atoi(strings.TrimSpace(string(output)))
	if err != nil || samplerPID <= 1 {
		return 0, fmt.Errorf("guest returned invalid cgroup sampler PID %q", strings.TrimSpace(string(output)))
	}
	return samplerPID, nil
}

func parseCgroupMemorySamples(data []byte) []calibrationPoint {
	scanner := bufio.NewScanner(bytes.NewReader(data))
	var points []calibrationPoint
	for scanner.Scan() {
		fields := strings.Split(scanner.Text(), "\t")
		if len(fields) != 5 {
			continue
		}
		timestamp, timestampErr := strconv.ParseInt(fields[0], 10, 64)
		uptime, uptimeErr := strconv.ParseFloat(fields[1], 64)
		current, currentErr := strconv.ParseInt(fields[2], 10, 64)
		memoryStat := parseMemoryStat(fields[3])
		inactive, hasInactive := memoryStat["inactive_file"]
		if timestampErr != nil || uptimeErr != nil || currentErr != nil || timestamp <= 0 || current < 0 || !hasInactive || inactive < 0 {
			continue
		}
		estimate := current - inactive
		if estimate < 0 {
			estimate = 0
		}
		points = append(points, calibrationPoint{
			TimestampUnixNS: timestamp, GuestUptimeSeconds: uptime, MemoryCurrentBytes: current,
			MemoryStatBytes: memoryStat, InactiveFileBytes: inactive, WorkingSetEstimateBytes: estimate,
			MemoryEventsLocal: parseMemoryEvents(fields[4]),
		})
	}
	return points
}

func parseMemoryStat(value string) map[string]int64 {
	result := make(map[string]int64)
	for _, entry := range strings.Split(value, ",") {
		key, raw, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		bytes, err := strconv.ParseInt(raw, 10, 64)
		if err == nil && bytes >= 0 {
			result[key] = bytes
		}
	}
	return result
}

func parseMemoryEvents(value string) map[string]uint64 {
	result := make(map[string]uint64)
	for _, entry := range strings.Split(value, ",") {
		key, raw, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		count, err := strconv.ParseUint(raw, 10, 64)
		if err == nil {
			result[key] = count
		}
	}
	return result
}

func calibrationOTLPSamples(requests []metricRequestObservation, clusterName, podName, podUID, containerID, runID string) []otlpCalibrationPoint {
	var points []otlpCalibrationPoint
	workingIndex := make(map[int64]int)
	usageByTime := make(map[int64]int64)
	for _, request := range requests {
		for _, point := range request.Points {
			if point.Cluster != clusterName || point.PodName != podName || point.PodUID != podUID ||
				point.ContainerName != workloadContainerName || point.RunID != runID ||
				!point.ValueValid || point.TimeUnixNano == 0 || point.TimeUnixNano > math.MaxInt64 {
				continue
			}
			observedContainerID := normalizeContainerID(point.ContainerID)
			expectedContainerID := normalizeContainerID(containerID)
			if observedContainerID != "" && expectedContainerID != "" && observedContainerID != expectedContainerID {
				continue
			}
			switch point.Metric {
			case "container.memory.working_set":
				sample := otlpCalibrationPoint{
					TimestampUnixNS: int64(point.TimeUnixNano), HostReceivedNS: request.HostReceivedUnixNS,
					WorkingSetBytes: point.Value,
				}
				if usage, ok := usageByTime[sample.TimestampUnixNS]; ok {
					sample.UsageBytes = usage
					sample.UsagePresent = true
				}
				workingIndex[sample.TimestampUnixNS] = len(points)
				points = append(points, sample)
			case "container.memory.usage":
				usageByTime[int64(point.TimeUnixNano)] = point.Value
				if index, ok := workingIndex[int64(point.TimeUnixNano)]; ok {
					points[index].UsageBytes = point.Value
					points[index].UsagePresent = true
				}
			default:
				continue
			}
		}
	}
	return points
}

func waitForCalibrationOTLP(ctx context.Context, receiver *otlpReceiver, podName, podUID string, timeout time.Duration) error {
	return poll(ctx, 250*time.Millisecond, timeout, func() (bool, error) {
		for _, request := range receiver.metricIngestionSnapshot() {
			for _, point := range request.Points {
				if point.PodName == podName && point.PodUID == podUID && point.Metric == "container.memory.working_set" {
					return true, nil
				}
			}
		}
		return false, nil
	})
}

func deleteCalibrationPod(ctx context.Context, cluster *clusterEnvironment, name string) error {
	if err := cluster.client.CoreV1().Pods(workNamespace).Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete calibration Pod %s: %w", name, err)
	}
	if err := poll(ctx, time.Second, 30*time.Second, func() (bool, error) {
		_, err := cluster.client.CoreV1().Pods(workNamespace).Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	}); err != nil {
		return fmt.Errorf("wait for calibration Pod %s deletion: %w", name, err)
	}
	return nil
}

func preparedCollectorConfigMatchesRun(config, clusterName, runID string) bool {
	clusterMarker := "key: cluster\n        value: " + clusterName + "\n"
	runMarker := "key: jccf.run.id\n        value: " + runID + "\n"
	return strings.Contains(config, clusterMarker) && strings.Contains(config, runMarker)
}

func ensureCollectorConfig(ctx context.Context, cluster *clusterEnvironment, configPath string) error {
	configBytes, err := os.ReadFile(configPath)
	if err != nil {
		return fmt.Errorf("read prepared Collector configuration %s: %w", configPath, err)
	}
	if !preparedCollectorConfigMatchesRun(string(configBytes), cluster.name, cluster.runID) {
		return errors.New("prepared Collector configuration does not match this run and cluster")
	}
	configMap, err := cluster.client.CoreV1().ConfigMaps(workNamespace).Get(ctx, "otel-collector", metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get Collector ConfigMap: %w", err)
	}
	if configMap.Data != nil && configMap.Data["collector.yaml"] == string(configBytes) {
		return nil
	}
	return replaceCollectorConfig(ctx, cluster, configPath)
}

func replaceCollectorConfig(ctx context.Context, cluster *clusterEnvironment, configPath string) error {
	configBytes, err := os.ReadFile(configPath)
	if err != nil {
		return fmt.Errorf("read prepared Collector config %s: %w", configPath, err)
	}
	config := string(configBytes)
	if !preparedCollectorConfigMatchesRun(config, cluster.name, cluster.runID) {
		return errors.New("prepared Collector configuration does not match this run and cluster")
	}
	configMaps := cluster.client.CoreV1().ConfigMaps(workNamespace)
	configMap, err := configMaps.Get(ctx, "otel-collector", metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get prepared Collector ConfigMap: %w", err)
	}
	if configMap.Data == nil {
		configMap.Data = make(map[string]string)
	}
	configMap.Data["collector.yaml"] = config
	if _, err := configMaps.Update(ctx, configMap, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("update prepared Collector configuration: %w", err)
	}
	pods := cluster.client.CoreV1().Pods(workNamespace)
	current, err := pods.Get(ctx, collectorPodName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get Collector Pod before config change: %w", err)
	}
	desired := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: current.Name, Namespace: current.Namespace,
			Labels: current.Labels, Annotations: current.Annotations,
		},
		Spec: *current.Spec.DeepCopy(),
	}
	if err := pods.Delete(ctx, current.Name, metav1.DeleteOptions{}); err != nil {
		return fmt.Errorf("delete Collector Pod for config reload: %w", err)
	}
	if err := poll(ctx, time.Second, 30*time.Second, func() (bool, error) {
		_, err := pods.Get(ctx, collectorPodName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	}); err != nil {
		return fmt.Errorf("wait for Collector Pod deletion: %w", err)
	}
	if _, err := pods.Create(ctx, desired, metav1.CreateOptions{}); err != nil {
		return fmt.Errorf("recreate Collector Pod with prepared config: %w", err)
	}
	if err := waitForPod(ctx, cluster, collectorPodName, true, 5*time.Minute); err != nil {
		return fmt.Errorf("wait for Collector after config change: %w", err)
	}
	collector, err := pods.Get(ctx, collectorPodName, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if imageDigestFromID(podImageID(collector)) != cluster.imageIDs["collector"] {
		return fmt.Errorf("Collector image changed during config reload: %q", podImageID(collector))
	}
	return nil
}

func calibrationCanRun(calibration samplingCalibration) bool {
	return calibrationPreservesRamp(calibration) && calibration.CollectorRestarts == 0 &&
		calibration.CollectorExportFailures == 0 && calibration.CadvisorScrapeErrors == 0 &&
		calibration.KubeletScrapeErrors == 0 && calibration.CollectorLogError == "" && calibration.ResourceOverheadError == "" &&
		calibration.ResourceOverhead.DurationMS > 0 && calibration.ResourceOverhead.Acceptable
}

func chooseSamplingInterval(candidates []samplingCalibration) samplingFrequencyEvaluation {
	evaluation := samplingFrequencyEvaluation{
		Candidates:             append([]samplingCalibration(nil), candidates...),
		TargetFrequencyHz:      60,
		WorkingSetEstimateNote: "The cgroups v2 comparison estimates working set as memory.current minus memory.stat inactive_file. This is an approximation and may differ from Kubernetes working_set implementation details. Source freshness uses Kubelet /stats/summary or explicit cAdvisor timestamps; Collector-generated timestamps are not treated as source freshness.",
	}
	selected := -1
	for index, candidate := range candidates {
		if !calibrationCanRun(candidate) || math.Min(candidate.EffectiveSourceFrequencyHz, candidate.OTLPDeliveryFrequencyHz) < evaluation.TargetFrequencyHz {
			continue
		}
		if selected < 0 || candidate.CollectionIntervalMS > candidates[selected].CollectionIntervalMS {
			selected = index
		}
	}
	if selected >= 0 {
		evaluation.CalibrationPassed = true
		evaluation.SelectionReason = "Selected the slowest candidate whose independent source update and OTLP delivery rates both reached at least 60 observations/s while preserving fidelity and staying within measured CPU overhead limits."
	} else {
		for index, candidate := range candidates {
			if calibrationCanRun(candidate) && (selected < 0 || candidate.CollectionIntervalMS < candidates[selected].CollectionIntervalMS) {
				selected = index
			}
		}
		if selected >= 0 {
			evaluation.CalibrationPassed = true
			evaluation.SelectionReason = "No candidate reached 60 source updates and OTLP deliveries per second; selected the fastest stable candidate that preserved memory fidelity and stayed within the measured overhead limit."
		} else {
			evaluation.SelectionReason = "No candidate passed source fidelity, Collector/Kubelet stability, export, and resource-overhead checks; selected the fastest attempted interval and marked calibration inconclusive."
		}
	}
	if selected >= 0 {
		chosen := candidates[selected]
		evaluation.SelectedInterval = chosen.CollectionIntervalMS
		evaluation.SelectedEffectiveMS = calibrationMedianDeliveryIntervalMS(chosen.OTLPSamples)
		evaluation.RateTargetReached = math.Min(chosen.EffectiveSourceFrequencyHz, chosen.OTLPDeliveryFrequencyHz) >= evaluation.TargetFrequencyHz
	} else if len(candidates) > 0 {
		evaluation.SelectedInterval = candidates[0].CollectionIntervalMS
		evaluation.SelectedEffectiveMS = calibrationMedianDeliveryIntervalMS(candidates[0].OTLPSamples)
	}
	return evaluation
}

func calibrationPreservesRamp(calibration samplingCalibration) bool {
	if calibration.CollectorRestarts != 0 || calibration.PodUID == "" || calibration.ContainerStartUnixNS <= 0 ||
		calibration.TerminationUnixNS <= calibration.ContainerStartUnixNS || calibration.FailureReason != "" ||
		len(calibration.KernelSamples) < 3 ||
		len(calibration.KubeletSamples) < 3 || len(calibration.CadvisorSamples) < 3 || len(calibration.OTLPSamples) < 3 ||
		len(calibration.KubeletSamplingErrors) > 0 || calibration.KernelSamplingError != "" {
		return false
	}
	kernel := make([]int64, len(calibration.KernelSamples))
	kernelSeries := make([]calibrationValue, len(calibration.KernelSamples))
	for index, sample := range calibration.KernelSamples {
		kernel[index] = sample.WorkingSetEstimateBytes
		kernelSeries[index] = calibrationValue{Timestamp: sample.TimestampUnixNS, Value: sample.WorkingSetEstimateBytes}
	}
	kubelet := make([]int64, len(calibration.KubeletSamples))
	kubeletSeries := make([]calibrationValue, len(calibration.KubeletSamples))
	for index, sample := range calibration.KubeletSamples {
		kubelet[index] = int64(sample.WorkingSetBytes)
		kubeletSeries[index] = calibrationValue{Timestamp: sample.TimestampUnixNS, Value: int64(sample.WorkingSetBytes)}
	}
	otlp := make([]int64, len(calibration.OTLPSamples))
	otlpSeries := make([]calibrationValue, len(calibration.OTLPSamples))
	for index, sample := range calibration.OTLPSamples {
		otlp[index] = sample.WorkingSetBytes
		otlpSeries[index] = calibrationValue{Timestamp: sample.TimestampUnixNS, Value: sample.WorkingSetBytes}
	}
	cadvisor := make([]int64, len(calibration.CadvisorSamples))
	for index, sample := range calibration.CadvisorSamples {
		cadvisor[index] = sample.WorkingSetBytes
	}
	if calibrationDistinct(kernel) < 3 || calibrationDistinct(kubelet) < 3 ||
		calibrationDistinct(cadvisor) < 3 || calibrationDistinct(otlp) < 3 {
		return false
	}
	// The three memory definitions are not expected to match exactly. Compare
	// their broad observed ranges within 10% of the configured limit, then check
	// that the first and final quarters show a real allocation progression.
	tolerance := calibration.MemoryLimitBytes / 10
	return calibrationRangesClose(kernel, kubelet, tolerance) &&
		calibrationRangesClose(kernel, cadvisor, tolerance) &&
		calibrationRangesClose(kernel, otlp, tolerance) &&
		calibrationRangesClose(cadvisor, otlp, tolerance) &&
		calibrationRangesClose(kubelet, otlp, tolerance) &&
		calibrationProgresses(kernelSeries, calibration.MemoryLimitBytes/100) &&
		calibrationProgresses(kubeletSeries, calibration.MemoryLimitBytes/100) &&
		calibrationProgresses(otlpSeries, calibration.MemoryLimitBytes/100) &&
		calibrationLargestGapMS(calibration.OTLPSamples) <= 3000
}

type calibrationValue struct {
	Timestamp int64
	Value     int64
}

func calibrationProgresses(values []calibrationValue, minimumIncrease int64) bool {
	if len(values) < 8 {
		return false
	}
	ordered := append([]calibrationValue(nil), values...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Timestamp < ordered[j].Timestamp })
	quarter := len(ordered) / 4
	if quarter < 2 {
		return false
	}
	first := make([]int64, quarter)
	last := make([]int64, quarter)
	for index := 0; index < quarter; index++ {
		first[index] = ordered[index].Value
		last[index] = ordered[len(ordered)-quarter+index].Value
	}
	sort.Slice(first, func(i, j int) bool { return first[i] < first[j] })
	sort.Slice(last, func(i, j int) bool { return last[i] < last[j] })
	return last[len(last)/2]-first[len(first)/2] >= minimumIncrease
}

func calibrationDistinct(values []int64) int {
	seen := make(map[int64]struct{}, len(values))
	for _, value := range values {
		seen[value] = struct{}{}
	}
	return len(seen)
}

func calibrationRange(values []int64) (int64, int64, bool) {
	if len(values) == 0 {
		return 0, 0, false
	}
	minimum, maximum := values[0], values[0]
	for _, value := range values[1:] {
		if value < minimum {
			minimum = value
		}
		if value > maximum {
			maximum = value
		}
	}
	return minimum, maximum, true
}

func calibrationRangesClose(left, right []int64, tolerance int64) bool {
	leftMin, leftMax, leftOK := calibrationRange(left)
	rightMin, rightMax, rightOK := calibrationRange(right)
	return leftOK && rightOK && absInt64(leftMin-rightMin) <= tolerance && absInt64(leftMax-rightMax) <= tolerance
}

func calibrationLargestGapMS(samples []otlpCalibrationPoint) int64 {
	timestamps := make([]int64, len(samples))
	for index, sample := range samples {
		timestamps[index] = sample.TimestampUnixNS
	}
	sort.Slice(timestamps, func(i, j int) bool { return timestamps[i] < timestamps[j] })
	var largest int64
	for index := 1; index < len(timestamps); index++ {
		gap := (timestamps[index] - timestamps[index-1]) / int64(time.Millisecond)
		if gap > largest {
			largest = gap
		}
	}
	return largest
}

func calibrationCoverageIntervalMS(evaluation samplingFrequencyEvaluation) int {
	interval := max(evaluation.SelectedInterval, evaluation.SelectedEffectiveMS)
	for _, selected := range evaluation.Candidates {
		if selected.CollectionIntervalMS != evaluation.SelectedInterval {
			continue
		}
		if sourceHz := selected.EffectiveSourceFrequencyHz; sourceHz > 0 {
			sourceInterval := int(math.Ceil(float64(time.Second/time.Millisecond) / sourceHz))
			if sourceInterval > interval {
				interval = sourceInterval
			}
		}
		for _, observed := range []int{
			calibrationMedianIntervalMS(selected.OTLPSamples),
			calibrationMedianDeliveryIntervalMS(selected.OTLPSamples),
		} {
			if observed > interval {
				interval = observed
			}
		}
		break
	}
	return interval
}

func calibrationMedianIntervalMS(samples []otlpCalibrationPoint) int {
	if len(samples) < 2 {
		return 0
	}
	timestamps := make([]int64, 0, len(samples))
	for _, sample := range samples {
		timestamps = append(timestamps, sample.TimestampUnixNS)
	}
	sort.Slice(timestamps, func(i, j int) bool { return timestamps[i] < timestamps[j] })
	intervals := make([]int64, 0, len(timestamps)-1)
	for index := 1; index < len(timestamps); index++ {
		if timestamps[index] > timestamps[index-1] {
			intervals = append(intervals, timestamps[index]-timestamps[index-1])
		}
	}
	if len(intervals) == 0 {
		return 0
	}
	sort.Slice(intervals, func(i, j int) bool { return intervals[i] < intervals[j] })
	return int(intervals[len(intervals)/2] / int64(time.Millisecond))
}

func calibrationMedianDeliveryIntervalMS(samples []otlpCalibrationPoint) int {
	timestamps := make([]int64, 0, len(samples))
	for _, sample := range samples {
		if sample.HostReceivedNS > 0 {
			timestamps = append(timestamps, sample.HostReceivedNS)
		}
	}
	return medianTimestampIntervalMS(timestamps)
}

func medianTimestampIntervalMS(timestamps []int64) int {
	if len(timestamps) < 2 {
		return 0
	}
	sort.Slice(timestamps, func(i, j int) bool { return timestamps[i] < timestamps[j] })
	intervals := make([]int64, 0, len(timestamps)-1)
	for index := 1; index < len(timestamps); index++ {
		if timestamps[index] > timestamps[index-1] {
			intervals = append(intervals, timestamps[index]-timestamps[index-1])
		}
	}
	if len(intervals) == 0 {
		return 0
	}
	sort.Slice(intervals, func(i, j int) bool { return intervals[i] < intervals[j] })
	return int(intervals[len(intervals)/2] / int64(time.Millisecond))
}

func assessCalibrationSources(calibration samplingCalibration) string {
	kernel := make([]int64, len(calibration.KernelSamples))
	for index, sample := range calibration.KernelSamples {
		kernel[index] = sample.WorkingSetEstimateBytes
	}
	kubelet := make([]int64, len(calibration.KubeletSamples))
	for index, sample := range calibration.KubeletSamples {
		kubelet[index] = int64(sample.WorkingSetBytes)
	}
	otlp := make([]int64, len(calibration.OTLPSamples))
	for index, sample := range calibration.OTLPSamples {
		otlp[index] = sample.WorkingSetBytes
	}
	kernelChanges := calibrationDistinct(kernel) >= 3
	kubeletChanges := calibrationDistinct(kubelet) >= 3
	otlpChanges := calibrationDistinct(otlp) >= 3
	cadvisor := make([]int64, len(calibration.CadvisorSamples))
	for index, sample := range calibration.CadvisorSamples {
		cadvisor[index] = sample.WorkingSetBytes
	}
	cadvisorChanges := calibrationDistinct(cadvisor) >= 3
	switch {
	case len(calibration.KernelSamples) == 0:
		return "No cgroups v2 memory.current samples were captured; source comparison is incomplete."
	case !kernelChanges && !kubeletChanges && !cadvisorChanges && !otlpChanges:
		return "memory.current, Kubelet summary, cAdvisor, and OTLP were stationary in this calibration window; no changing ramp was available to compare."
	case kernelChanges && !kubeletChanges:
		return "memory.current changed while Kubelet /stats/summary stayed flat; the limitation is upstream of OpenTelemetry."
	case kubeletChanges && !otlpChanges:
		return "Kubelet /stats/summary changed while matching OTLP working-set samples stayed flat or absent; investigate Collector collection, export, and identity correlation."
	case kernelChanges && kubeletChanges && cadvisorChanges && otlpChanges &&
		calibrationRangesClose(kernel, kubelet, calibration.MemoryLimitBytes/10) &&
		calibrationRangesClose(kernel, cadvisor, calibration.MemoryLimitBytes/10) &&
		calibrationRangesClose(kernel, otlp, calibration.MemoryLimitBytes/10) &&
		calibrationRangesClose(kubelet, otlp, calibration.MemoryLimitBytes/10) &&
		calibrationRangesClose(cadvisor, otlp, calibration.MemoryLimitBytes/10):
		return "cgroups, Kubelet summary, cAdvisor, and OTLP show a changing ramp with broad ranges within 10% of the memory limit; kernel working set is approximated as memory.current minus inactive_file."
	case kernelChanges && kubeletChanges && cadvisorChanges && otlpChanges:
		return "All four source views change, but their ranges differ; inspect timestamp alignment, cgroup identity, and the memory.current minus inactive_file approximation before interpreting the distributions."
	default:
		return "The calibration views differ or contain too few distinct values; no source bottleneck is assigned from this run."
	}
}

func waitForFutureEvidence(ctx context.Context, cluster *clusterEnvironment, receiver *otlpReceiver, timeout time.Duration) error {
	err := poll(ctx, time.Second, timeout, func() (bool, error) {
		evidence := podAndPredictionEvidenceFromOTLP(receiver, cluster.name, nil, cluster.podUIDs)
		for _, fixture := range javaFixtures {
			name := fixtureName(fixture.Major)
			item := evidence[name]
			if item == nil || !receiver.hasWorkingSetSample(cluster.name, cluster.runID, name,
				cluster.podUIDs[name], cluster.containerID[name]) ||
				item.Pod.Phase == "" || item.Pod.ContainerStartNS <= 0 || item.Pod.TerminationUnixNS <= item.Pod.ContainerStartNS ||
				item.Pod.OOMKilled == nil || item.Pod.ExitCode == nil || item.Pod.TerminationReason == "" {
				return false, nil
			}
		}
		return true, nil
	})
	if err == nil {
		return nil
	}
	evidence := podAndPredictionEvidenceFromOTLP(receiver, cluster.name, nil, cluster.podUIDs)
	var missing []string
	for _, fixture := range javaFixtures {
		name := fixtureName(fixture.Major)
		item := evidence[name]
		if item == nil {
			missing = append(missing, name+": no OTLP records")
			continue
		}
		var fields []string
		if item.Pod.Phase == "" {
			fields = append(fields, "pod phase")
		}
		if item.Pod.ContainerStartNS <= 0 {
			fields = append(fields, "container start timestamp")
		}
		if item.Pod.TerminationUnixNS <= item.Pod.ContainerStartNS {
			fields = append(fields, "container termination timestamp")
		}
		if item.Pod.TerminationReason == "" || item.Pod.ExitCode == nil {
			fields = append(fields, "termination reason/exit code")
		}
		if !receiver.hasWorkingSetSample(cluster.name, cluster.runID, name, cluster.podUIDs[name], cluster.containerID[name]) {
			fields = append(fields, "memory samples")
		}
		if len(fields) > 0 {
			missing = append(missing, name+": missing "+strings.Join(fields, ", "))
		}
	}
	return fmt.Errorf("%w; missing future OTLP evidence: %s; %s", err, strings.Join(missing, "; "), otlpSummary(receiver))
}

func assertNoJCCFInFuture(ctx context.Context, cluster *clusterEnvironment, receiver *otlpReceiver) error {
	lines := []string{
		"set -eu",
		"if pgrep -x jccf >/dev/null; then exit 1; fi",
		"programs=$(bpftool prog show)",
		"maps=$(bpftool map show)",
		"if printf '%s\\n' \"$programs\" \"$maps\" | grep -E 'scan_task_vma|jccf_events|jccf_seen'; then exit 1; fi",
	}
	if _, err := guestRoot(ctx, cluster, strings.Join(lines, "\n")); err != nil {
		return fmt.Errorf("JCCF process or BPF objects found in future cluster %s: %w", cluster.name, err)
	}
	logs, _ := receiver.snapshot()
	for _, resourceLogs := range logs {
		if stringValue(resourceAttributes(resourceLogs.GetResource())["cluster"]) != cluster.name {
			continue
		}
		for _, scope := range resourceLogs.GetScopeLogs() {
			for _, record := range scope.GetLogRecords() {
				attributes := mergedAttributes(resourceLogs.GetResource(), record)
				if stringValue(attributes["service.name"]) == "jccf" ||
					record.GetEventName() == "jccf.compatibility.predicted" ||
					record.GetEventName() == "jccf.fingerprint.failed" {
					return fmt.Errorf("JCCF telemetry was received in future cluster %s", cluster.name)
				}
			}
		}
	}
	return nil
}

func cleanupWorkloads(ctx context.Context, clusters []*clusterEnvironment) error {
	var cleanupErrors []string
	for _, cluster := range clusters {
		if cluster.client == nil {
			config, err := clientcmd.BuildConfigFromFlags("", cluster.kubeconfig)
			if err != nil {
				cleanupErrors = append(cleanupErrors, fmt.Sprintf("%s kubeconfig: %v", cluster.name, err))
				continue
			}
			cluster.client, err = kubernetes.NewForConfig(config)
			if err != nil {
				cleanupErrors = append(cleanupErrors, fmt.Sprintf("%s client: %v", cluster.name, err))
				continue
			}
		}
		selector := experimentLabel + "=" + cluster.runID
		if err := cluster.client.CoreV1().Pods(workNamespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{LabelSelector: selector}); err != nil {
			cleanupErrors = append(cleanupErrors, fmt.Sprintf("%s Pods: %v", cluster.name, err))
		}
		configMaps := cluster.client.CoreV1().ConfigMaps(workNamespace)
		configMap, err := configMaps.Get(ctx, "jccf-workload", metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			cleanupErrors = append(cleanupErrors, fmt.Sprintf("%s workload ConfigMap lookup: %v", cluster.name, err))
		} else if err == nil && configMap.Labels[experimentLabel] == cluster.runID {
			if err := configMaps.Delete(ctx, configMap.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				cleanupErrors = append(cleanupErrors, fmt.Sprintf("%s workload ConfigMap: %v", cluster.name, err))
			}
		}
	}
	if len(cleanupErrors) > 0 {
		return fmt.Errorf("clean up experiment resources: %s", strings.Join(cleanupErrors, "; "))
	}
	return nil
}

func observedIntervalMS(samples []memorySample) int {
	if len(samples) < 2 {
		return 0
	}
	timestamps := make([]int64, len(samples))
	for index, sample := range samples {
		timestamps[index] = sample.Timestamp
	}
	sort.Slice(timestamps, func(i, j int) bool { return timestamps[i] < timestamps[j] })
	intervals := make([]int64, 0, len(timestamps)-1)
	for index := 1; index < len(timestamps); index++ {
		if timestamps[index] != timestamps[index-1] {
			intervals = append(intervals, timestamps[index]-timestamps[index-1])
		}
	}
	if len(intervals) == 0 {
		return 0
	}
	sort.Slice(intervals, func(i, j int) bool { return intervals[i] < intervals[j] })
	return int(intervals[len(intervals)/2] / int64(time.Millisecond))
}

func collectEvidence(receiver *otlpReceiver, clusters []*clusterEnvironment) collectedEvidence {
	collected := collectedEvidence{
		prediction:   make(map[string]*fixtureEvidence),
		observations: make(map[string]*fixtureEvidence),
	}
	if receiver == nil || len(clusters) != 2 {
		return collected
	}
	collected.prediction = observationsFromOTLP(receiver, clusters[0].name, pidFixtureMap(clusters[0]), clusters[0].podUIDs, clusters[0].containerID, time.Duration(clusters[0].coverageIntervalMS)*time.Millisecond)
	collected.observations = observationsFromOTLP(receiver, clusters[1].name, nil, clusters[1].podUIDs, clusters[1].containerID, time.Duration(clusters[1].coverageIntervalMS)*time.Millisecond)
	clock := buildClockDiagnostics(clusters[1])
	restartCount := clock.CollectorRestartsDuringMeasurement
	restartFree := clusters[1].collectorRestartsAtMeasurementStart >= 0 &&
		clusters[1].collectorRestartsAtMeasurementEnd >= 0 && restartCount == 0
	collectorLogsAvailable := !clusterCollectorLogFailure(clusters[1])
	collectorExportErrorFree := collectorLogsAvailable && clock.CollectorExportFailureCount == 0
	clockStable := clock.MeasurementStart.VMAvailable && clock.MeasurementEnd.VMAvailable &&
		absInt64(clock.MeasurementGuestWallVsUptimeDeltaNS) <= int64(2*time.Second) &&
		absInt64(clock.MeasurementGuestWallVsHostWallDeltaNS) <= int64(2*time.Second) &&
		absInt64(clock.MeasurementGuestUptimeVsHostDeltaNS) <= int64(2*time.Second) && clock.GuestNTPDisabled
	for _, observation := range collected.observations {
		quality := observation.MemoryQuality
		quality.CollectorRestarts = restartCount
		quality.CollectorRestartFree = restartFree
		quality.CollectorLogsAvailable = collectorLogsAvailable
		quality.CollectorExportFailures = clock.CollectorExportFailureCount
		quality.CollectorExportErrorFree = collectorExportErrorFree
		quality.GuestVMAvailable = clock.Start.VMAvailable && clock.End.VMAvailable
		quality.GuestClockStable = clockStable
		quality.SuitableForDistribution = quality.SuitableForDistribution && restartFree && collectorExportErrorFree &&
			quality.GuestVMAvailable && clockStable
		observation.MemoryQuality = quality
	}
	return collected
}

func clusterCollectorLogFailure(cluster *clusterEnvironment) bool {
	return cluster.collectorLogFailure != "" || cluster.collectorLogSince.IsZero() || cluster.collectorPodUID == ""
}

func absInt64(value int64) int64 {
	if value < 0 {
		return -value
	}
	return value
}

func evaluatePredictions(receiver *otlpReceiver, clusters []*clusterEnvironment) experimentReport {
	report := emptyExperimentReport(clusters)
	if len(clusters) != 2 {
		report.OK = false
		report.Issues = append(report.Issues, "expected exactly two cluster environments")
		return report
	}
	evidence := collectEvidence(receiver, clusters)
	report.Environment.Present.Kernel = clusters[0].kernel
	report.Environment.Future.Kernel = clusters[1].kernel
	report.FutureObservationStartUnixNano = clusters[1].observationStartUnixNano
	if clusters[1].samplingEvaluation != nil {
		report.SamplingEvaluation = clusters[1].samplingEvaluation
		report.Workload.SamplingIntervalMS = clusters[1].samplingIntervalMS
		report.Workload.RequestedSamplingIntervalMS = clusters[1].samplingIntervalMS
		report.Workload.EffectiveSamplingIntervalMS = clusters[1].samplingEvaluation.SelectedEffectiveMS
		for _, candidate := range clusters[1].samplingEvaluation.Candidates {
			if candidate.CollectionIntervalMS == clusters[1].samplingIntervalMS {
				report.Visualization.SamplingFrequencyHz = int(math.Round(candidate.OTLPDeliveryFrequencyHz))
				break
			}
		}
	}
	report.OK = true
	report.MemoryQualityOK = true
	if clusters[1].samplingEvaluation == nil || !clusters[1].samplingEvaluation.CalibrationPassed {
		report.MemoryQualityOK = false
		reason := "1-second and 500-ms calibration did not establish source fidelity and an allocation ramp"
		if clusters[1].samplingEvaluation != nil {
			reason = clusters[1].samplingEvaluation.SelectionReason
		}
		report.MemoryQualityIssues = append(report.MemoryQualityIssues, "sampling calibration failed: "+reason)
	}
	for _, cluster := range clusters {
		report.ClockDiagnostics = append(report.ClockDiagnostics, buildClockDiagnostics(cluster))
	}
	if clusters[0].kernel != clusters[1].kernel {
		report.OK = false
		report.Issues = append(report.Issues, fmt.Sprintf("kernel versions differ: %s runs %s, %s runs %s",
			clusters[0].name, clusters[0].kernel, clusters[1].name, clusters[1].kernel))
	}

	for _, fixture := range javaFixtures {
		name := fixtureName(fixture.Major)
		prediction := evidence.prediction[name]
		observation := evidence.observations[name]
		if prediction == nil {
			prediction = &fixtureEvidence{}
		}
		if observation == nil {
			observation = &fixtureEvidence{}
		}
		result := fixtureResult{
			Fixture: name,
			Image:   fixture.Image,
			Digest:  fixture.Digest,
			JVM:     reportJVM{IdentitySource: "JCCF eBPF finding; independently verified OCI image digest"},
			Prediction: reportPrediction{
				Evidence: "no JCCF prediction was received",
			},
		}
		result.Diagnostic = clusters[1].diagnostics[name]
		if result.Diagnostic.Source == "" {
			result.Diagnostic = reportDiagnostic{
				Source: "jcmd VM.flags -all", K3sVersion: clusters[1].version,
				Cgroups: clusters[1].cgroups, Architecture: clusters[1].architecture,
				ContainerMemoryLimitBytes: clusters[1].limits[name],
				FailureReason:             "isolated diagnostic was not run",
			}
		}
		if prediction.Finding != nil {
			result.Prediction = reportPrediction{
				Support:              prediction.Finding.Support,
				Risk:                 prediction.Finding.Risk,
				Evidence:             prediction.Finding.Evidence,
				ObservedTimeUnixNano: prediction.Finding.ObservedTimeUnixNano,
				ProcessStartTimeNS:   prediction.Finding.StartTimeNS,
				CgroupID:             prediction.Finding.CgroupID,
			}
			report.Findings++
			result.JVM.Version = prediction.Finding.Version
			result.JVM.Vendor = prediction.Finding.Vendor
			result.JVM.Architecture = "amd64"
			result.JVM.HotSpot = true
		} else if prediction.FingerprintError != nil {
			code := prediction.FingerprintError.ErrorCode
			result.Prediction.Evidence = "fingerprinting failed; no compatibility prediction was produced"
			result.Prediction.ProcessStartTimeNS = prediction.FingerprintError.StartTimeNS
			result.Prediction.CgroupID = prediction.FingerprintError.CgroupID
			result.Prediction.FingerprintErrorCode = &code
		}

		limit := clusters[1].limits[name]
		result.Observation = reportObservation{
			PodUID:                     clusters[1].podUIDs[name],
			ContainerMemoryLimitBytes:  limit,
			OOMKilled:                  observation.Pod.OOMKilled,
			ExitCode:                   observation.Pod.ExitCode,
			ContainerStartTimeUnixNano: observation.Pod.ContainerStartNS,
			TerminationTimeUnixNano:    observation.Pod.TerminationUnixNS,
			PodPhase:                   observation.Pod.Phase,
			RestartCount:               observation.Pod.RestartCount,
			MemorySamples:              len(observation.Samples),
			DistinctWorkingSetValues:   distinctWorkingSetValues(observation.Samples),
			LateMemorySamples:          observation.MemoryQuality.SamplesAfterTermination,
			RawMemorySamples:           make([]reportMemorySample, 0, len(observation.Samples)),
			ObservedSamplingIntervalMS: observedIntervalMS(observation.Samples),
			MemoryPercentageDefinition: "100 * container.memory.working_set / effective_cgroup_memory_limit",
		}
		result.MemoryQuality = observation.MemoryQuality
		if !result.MemoryQuality.SuitableForDistribution {
			report.MemoryQualityOK = false
			report.MemoryQualityIssues = append(report.MemoryQualityIssues,
				fmt.Sprintf("%s memory observations fail quality gates: coverage=%.3f largest_gap_ms=%d gaps_over_3s=%d regressions=%d conflicting_duplicates=%d discarded_invalid_lifecycle=%d accepted_invalid_lifecycle=%d identity_ambiguity=%d collector_restarts=%d collector_logs_available=%t collector_export_failures=%d",
					name, result.MemoryQuality.CoverageRatio, result.MemoryQuality.LargestGapMS,
					result.MemoryQuality.GapsOver3s, result.MemoryQuality.TimestampRegressions,
					result.MemoryQuality.ConflictingDuplicates, result.MemoryQuality.DiscardedInvalidLifecycleSamples,
					result.MemoryQuality.AcceptedInvalidLifecycleSamples,
					result.MemoryQuality.PodIdentityAmbiguity, result.MemoryQuality.CollectorRestarts,
					result.MemoryQuality.CollectorLogsAvailable, result.MemoryQuality.CollectorExportFailures))
		}
		if observation.Pod.TerminationReason != "" {
			reason := observation.Pod.TerminationReason
			result.Observation.TerminationReason = &reason
		}
		if len(observation.Samples) > 0 {
			maxWorking, maxUsage := int64(0), int64(0)
			hasUsage := false
			for _, sample := range observation.Samples {
				result.Observation.RawMemorySamples = append(result.Observation.RawMemorySamples, reportMemorySample{
					TimestampUnixNano:  sample.Timestamp,
					HostReceivedUnixNS: sample.HostReceivedUnixNS,
					HostElapsedNS:      sample.HostElapsedSinceRun,
					ArrivalSequence:    sample.ArrivalSequence,
					PodUID:             sample.PodUID,
					ContainerName:      sample.Container,
					ContainerID:        sample.ContainerID,
					WorkingSetBytes:    sample.Working,
					MemoryUsageBytes:   sample.Usage,
					MemoryUsagePresent: sample.HasUsage,
					MemoryLimitBytes:   limit,
				})
				if sample.Working > maxWorking {
					maxWorking = sample.Working
				}
				if sample.HasUsage && sample.Usage > maxUsage {
					maxUsage = sample.Usage
				}
				if sample.HasUsage {
					hasUsage = true
				}
			}
			result.Observation.MaxWorkingSetBytes = &maxWorking
			if hasUsage {
				result.Observation.MemoryUsageBytes = &maxUsage
			}
			result.Observation.ObservedSamplesPerMinute = float64(len(observation.Samples)) * 60 / float64(workloadSeconds)
		}
		if prediction.Finding != nil {
			result.Evaluation = classifyEvaluation(prediction.Finding.Support, result.Diagnostic, observation.Pod)
		} else {
			result.Evaluation = "inconclusive"
		}
		report.Summary[result.Evaluation]++
		report.Results = append(report.Results, result)

		// Kubernetes independently checked each Pod's OCI image ID. No
		// application output is used as identity or capability evidence.
		predictionBeforeObservation := prediction.Finding != nil &&
			clusters[1].observationStartUnixNano > 0 &&
			prediction.Finding.ObservedTimeUnixNano < clusters[1].observationStartUnixNano
		var fixtureIssues []string
		if prediction.Finding == nil {
			if prediction.FingerprintError != nil {
				fixtureIssues = append(fixtureIssues, fmt.Sprintf("JCCF fingerprint failed with error code %d", prediction.FingerprintError.ErrorCode))
			} else {
				fixtureIssues = append(fixtureIssues, "missing JCCF prediction")
			}
		} else {
			if !predictionBeforeObservation {
				fixtureIssues = append(fixtureIssues, "prediction was not emitted before the future observation phase")
			}
			if majorFromVersion(prediction.Finding.Version) != fixture.Major {
				fixtureIssues = append(fixtureIssues, "prediction has the wrong JVM identity")
			}
			if prediction.Finding.Evidence == "" {
				fixtureIssues = append(fixtureIssues, "prediction has no capability evidence")
			}
			if prediction.Finding.Support != "supported" && prediction.Finding.Support != "unsupported" && prediction.Finding.Support != "unknown" {
				fixtureIssues = append(fixtureIssues, "prediction has an invalid compatibility status")
			}
			if prediction.Finding.Risk != "memory_limit" && prediction.Finding.Risk != "no_known_risk" && prediction.Finding.Risk != "insufficient_evidence" {
				fixtureIssues = append(fixtureIssues, "prediction has an invalid risk category")
			}
		}
		if limit != memoryLimit {
			fixtureIssues = append(fixtureIssues, fmt.Sprintf("effective cgroup memory limit is %d bytes, want %d", limit, memoryLimit))
		}
		if observation.Pod.OOMKilled == nil || observation.Pod.ExitCode == nil || observation.Pod.TerminationReason == "" {
			fixtureIssues = append(fixtureIssues, "Pod termination evidence is incomplete")
		}
		if len(fixtureIssues) > 0 {
			report.OK = false
			report.Issues = append(report.Issues, name+": "+strings.Join(fixtureIssues, "; "))
		}
		if fixture.Major >= 15 && observation.Pod.OOMKilled != nil && *observation.Pod.OOMKilled {
			report.OK = false
			report.Issues = append(report.Issues, fmt.Sprintf("control %s was OOMKilled under the same workload", name))
		}
	}
	if report.Findings != len(javaFixtures) {
		report.OK = false
	}
	return report
}

type compactResult struct {
	Version   string     `json:"version"`
	Supported *bool      `json:"supported"`
	HeapBytes *int64     `json:"heap_bytes"`
	OOM       *bool      `json:"oom"`
	Samples   [][2]int64 `json:"samples"`
}

func compactResults(report experimentReport) ([]compactResult, error) {
	results := make([]compactResult, 0, len(report.Results))
	for _, fixture := range report.Results {
		observation := fixture.Observation
		result := compactResult{
			Version: fixture.JVM.Version,
			OOM:     observation.OOMKilled,
			Samples: make([][2]int64, 0, len(observation.RawMemorySamples)),
		}
		switch fixture.Prediction.Support {
		case "supported":
			result.Supported = boolPointer(true)
		case "unsupported":
			result.Supported = boolPointer(false)
		case "", "unknown":
		default:
			return nil, fmt.Errorf("%s: unexpected prediction support %q", fixture.Fixture, fixture.Prediction.Support)
		}
		if diagnostic := fixture.Diagnostic; diagnostic.Success && diagnostic.MatchedConfiguration {
			result.HeapBytes = diagnostic.MaxHeapBytes
		}
		start := observation.ContainerStartTimeUnixNano
		for index, sample := range observation.RawMemorySamples {
			if start <= 0 || sample.TimestampUnixNano < start || sample.WorkingSetBytes < 0 {
				return nil, fmt.Errorf("%s: invalid memory sample %d (start=%d, timestamp=%d, working set=%d)",
					fixture.Fixture, index, start, sample.TimestampUnixNano, sample.WorkingSetBytes)
			}
			result.Samples = append(result.Samples, [2]int64{
				(sample.TimestampUnixNano - start) / int64(time.Millisecond), sample.WorkingSetBytes,
			})
		}
		results = append(results, result)
	}
	return results, nil
}

func writeResults(report experimentReport) error {
	if report.Run.ID == "" || !isSHA256(report.Run.SourceDigest) || !isSHA256(report.Run.CollectorConfigDigest) {
		return errors.New("refusing to write results without a valid experiment run identity")
	}
	results, err := compactResults(report)
	if err != nil {
		return err
	}
	encoded, err := json.MarshalIndent(results, "", "  ")
	if err != nil {
		return fmt.Errorf("encode results.json: %w", err)
	}
	encoded = append(encoded, '\n')
	file, err := os.CreateTemp(".", ".results.json-*")
	if err != nil {
		return fmt.Errorf("create temporary results file: %w", err)
	}
	defer os.Remove(file.Name())
	_, writeErr := file.Write(encoded)
	closeErr := file.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		return fmt.Errorf("write temporary results file: %w", err)
	}
	// A plain rename would replace an existing report if two writers raced.
	if err := unix.Renameat2(unix.AT_FDCWD, file.Name(), unix.AT_FDCWD, "results.json", unix.RENAME_NOREPLACE); err != nil {
		if errors.Is(err, os.ErrExist) {
			return errors.New("results.json already exists; use make all to start a new run")
		}
		return fmt.Errorf("publish results.json: %w", err)
	}
	return nil
}

func writeFrequencyTrails(results []fixtureResult, run reportRun) error {
	encoded, err := renderFrequencyTrails(results)
	if err != nil {
		return fmt.Errorf("render frequency-trails.svg: %w", err)
	}
	metadata := "<!-- JCCF run_id=" + run.ID + " source_digest=" + run.SourceDigest +
		" collector_config_digest=" + run.CollectorConfigDigest + " -->\n</svg>"
	encoded = bytes.Replace(encoded, []byte("</svg>"), []byte(metadata), 1)
	if err := os.WriteFile("frequency-trails.svg", encoded, 0644); err != nil {
		return fmt.Errorf("write frequency-trails.svg: %w", err)
	}
	return nil
}

func TestFrequencyTrailsSVG(t *testing.T) {
	results := frequencyTrailsReferenceResults()
	encoded, err := renderFrequencyTrails(results)
	if err != nil {
		t.Fatal(err)
	}
	if err := validateSVG(encoded); err != nil {
		t.Fatalf("rendered SVG is invalid: %v", err)
	}
	again, err := renderFrequencyTrails(results)
	if err != nil || !bytes.Equal(encoded, again) {
		t.Fatalf("rendering is not deterministic: err=%v", err)
	}

	curves := make(map[string]int)
	labels := make(map[string]string)
	labelOrder := make([]string, 0, len(results))
	trailFills := make(map[string]string)
	visibleText := make([]string, 0, len(results))
	width, height := 0.0, 0.0
	baselineCount := 0
	circleCount := 0
	domains := make(map[string]bool)
	activeText := false
	activeFixture := ""
	decoder := xml.NewDecoder(bytes.NewReader(encoded))
	for {
		token, err := decoder.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if text, ok := token.(xml.CharData); ok && activeText {
			value := strings.TrimSpace(string(text))
			if value != "" {
				visibleText = append(visibleText, value)
				labels[activeFixture] = value
				labelOrder = append(labelOrder, value)
			}
		}
		if end, ok := token.(xml.EndElement); ok && end.Name.Local == "text" {
			activeText = false
			activeFixture = ""
		}
		start, ok := token.(xml.StartElement)
		if !ok {
			continue
		}
		attributes := make(map[string]string, len(start.Attr))
		for _, attribute := range start.Attr {
			attributes[attribute.Name.Local] = attribute.Value
		}
		if start.Name.Local == "svg" {
			width, _ = strconv.ParseFloat(attributes["width"], 64)
			height, _ = strconv.ParseFloat(attributes["height"], 64)
		}
		if start.Name.Local == "circle" {
			circleCount++
		}
		switch attributes["class"] {
		case "trail-baseline":
			baselineCount++
			domains[attributes["data-domain-max-percent"]] = true
			x1, _ := strconv.ParseFloat(attributes["x1"], 64)
			x2, _ := strconv.ParseFloat(attributes["x2"], 64)
			if x1 != frequencyTrailsLeft || x2 != frequencyTrailsWidth-frequencyTrailsRight {
				t.Errorf("baseline endpoints = %.3f..%.3f, want shared plot bounds", x1, x2)
			}
		case "memory-cost-trail":
			fixture := attributes["data-fixture"]
			curves[fixture]++
			style := attributes["style"]
			for _, declaration := range strings.Split(style, ";") {
				property, value, ok := strings.Cut(declaration, ":")
				if ok && property == "fill" && trailFills[fixture] == "" {
					trailFills[fixture] = value
				}
			}
			if !strings.HasSuffix(strings.TrimSpace(attributes["d"]), "Z") {
				t.Errorf("trail for %s is not a closed filled path", fixture)
			}
			if err := assertTrailPathBounds(attributes["d"], frequencyTrailsLeft,
				frequencyTrailsWidth-frequencyTrailsRight); err != nil {
				t.Error(err)
			}
			if !strings.Contains(style, "fill-opacity:0.94") ||
				!strings.Contains(style, "stroke-width:0.8") {
				t.Errorf("memory-cost trail style = %q, want specified fill and stroke", attributes["style"])
			}
		case "jdk-version-label":
			activeText = true
			activeFixture = attributes["data-fixture"]
		}
	}
	if width != frequencyTrailsWidth || height != frequencyTrailsHeight {
		t.Errorf("SVG dimensions = %.0fx%.0f, want %.0fx%.0f", width, height, frequencyTrailsWidth, frequencyTrailsHeight)
	}
	if len(curves) != 9 || baselineCount != 9 {
		t.Errorf("rendered %d distributions and %d baselines; want nine of each", len(curves), baselineCount)
	}
	if len(domains) != 1 || domains["110.000"] != true {
		t.Errorf("shared plot domains = %v; want one 110%% domain", domains)
	}
	if circleCount != 0 || strings.Contains(string(encoded), "rug-mark") {
		t.Errorf("final SVG contains %d circles or rug-mark metadata", circleCount)
	}
	if strings.Contains(string(encoded), "mvalue-label") || strings.Contains(string(encoded), "frequency-trails") ||
		strings.Contains(string(encoded), "debug-axis") {
		t.Fatal("final SVG contains a retired label, plot mode, or diagnostic axis")
	}
	for _, fixture := range javaFixtures {
		if curves[fixtureName(fixture.Major)] == 0 {
			t.Errorf("no density trail rendered for Java %d", fixture.Major)
		}
	}
	if len(visibleText) != 9 || len(labels) != 9 {
		t.Fatalf("rendered %d visible labels for %d fixtures; want nine exact JDK versions", len(visibleText), len(labels))
	}
	for index, fixture := range javaFixtures {
		fixtureResult := results[index]
		if got, want := labels[fixtureName(fixture.Major)], fixtureResult.JVM.Version; got != want {
			t.Errorf("visible JDK version for Java %d = %q, want %q", fixture.Major, got, want)
		}
	}
	if !sort.SliceIsSorted(labelOrder, func(i, j int) bool {
		return majorFromVersion(labelOrder[i]) > majorFromVersion(labelOrder[j])
	}) {
		t.Errorf("JDK labels are not in descending major-version order: %v", labelOrder)
	}
	wantPalette := []string{
		"#EE3600", "#FF9900", "#FFC900", "#F36B00", "#E92700",
		"#FFB300", "#F47D00", "#FFDA00", "#F14A00",
	}
	for index, major := range []int{16, 15, 14, 13, 12, 11, 10, 9, 8} {
		fixture := fixtureName(major)
		if got := trailFills[fixture]; got != wantPalette[index] {
			t.Errorf("Java %d trail fill = %q, want palette[%d] %q", major, got, index, wantPalette[index])
		}
	}
}

func TestMemoryCostTrailRunMetadata(t *testing.T) {
	oldDirectory, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	if err := os.Chdir(directory); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chdir(oldDirectory); err != nil {
			t.Errorf("restore working directory: %v", err)
		}
	})
	run := reportRun{ID: "run-waterfall", SourceDigest: strings.Repeat("a", 64), CollectorConfigDigest: strings.Repeat("b", 64)}
	if err := writeFrequencyTrails(frequencyTrailsReferenceResults(), run); err != nil {
		t.Fatal(err)
	}
	artifacts := frequencyTrailsParameters().Artifacts
	if !reflect.DeepEqual(artifacts, []string{"frequency-trails.svg"}) {
		t.Fatalf("final SVG artifacts = %v; want only frequency-trails.svg", artifacts)
	}
	for _, name := range artifacts {
		encoded, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		if err := validateSVG(encoded); err != nil {
			t.Errorf("%s is invalid: %v", name, err)
		}
		if !bytes.Contains(encoded, []byte("run_id=run-waterfall")) ||
			!bytes.Contains(encoded, []byte(run.SourceDigest)) ||
			!bytes.Contains(encoded, []byte(run.CollectorConfigDigest)) {
			t.Errorf("%s does not identify its run and source configuration", name)
		}
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "frequency-trails.svg" {
		t.Fatalf("generated files = %v; want only frequency-trails.svg", entries)
	}
}

func TestMemoryCostAndMValue(t *testing.T) {
	cost, err := memoryCostDensity([]float64{1, 1, 1}, []float64{10, 20, 30})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cost, []float64{10, 20, 30}) {
		t.Fatalf("memory cost density = %v, want utilization-weighted frequency", cost)
	}
	for _, testCase := range []struct {
		name string
		data []float64
		want float64
	}{
		{"unimodal", []float64{0, .25, .5, .75, 1, .75, .5, .25, 0}, 2},
		{"bimodal", []float64{0, .5, 1, .5, 0, .5, 1, .5, 0}, 4},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := mvalue(testCase.data)
			if err != nil || math.Abs(got-testCase.want) > 1e-12 {
				t.Fatalf("mvalue = %.12g, err=%v; want %.12g", got, err, testCase.want)
			}
			scaled := make([]float64, len(testCase.data))
			for index, value := range testCase.data {
				scaled[index] = value * 17
			}
			got, err = mvalue(scaled)
			if err != nil || math.Abs(got-testCase.want) > 1e-12 {
				t.Fatalf("scaled mvalue = %.12g, err=%v; want invariant %.12g", got, err, testCase.want)
			}
		})
	}
	if _, err := mvalue([]float64{0, math.NaN()}); err == nil {
		t.Fatal("mvalue accepted NaN density")
	}
}

func TestFrequencyTrailAnalysisUsesBandwidthSensitivityAndActivePhase(t *testing.T) {
	result := testFrequencyResult("java-9", []float64{10, 20, 30, 40}, "Completed")
	start := int64(100 * time.Second)
	result.Observation.ContainerStartTimeUnixNano = start
	for index := range result.Observation.RawMemorySamples {
		result.Observation.RawMemorySamples[index].TimestampUnixNano = start + int64(index+1)*int64(time.Second)
	}
	result.Observation.RawMemorySamples[2].TimestampUnixNano = start + int64(45*time.Second)
	result.Observation.RawMemorySamples[3].TimestampUnixNano = start + int64(46*time.Second)
	trails, _, _, err := prepareFrequencyTrails([]fixtureResult{result})
	if err != nil {
		t.Fatal(err)
	}
	if len(trails) != 1 || !reflect.DeepEqual(trails[0].samples, []float64{30, 40}) {
		t.Fatalf("active phase samples = %+v; want only samples at/after 45s", trails)
	}
	if len(result.Observation.RawMemorySamples) != 4 {
		t.Fatal("phase filtering modified the original OTLP observations")
	}
	if len(trails[0].modalityEstimates) != len(frequencyTrailsModalityBandwidths) {
		t.Fatalf("mvalue sensitivity results = %d, want %d", len(trails[0].modalityEstimates), len(frequencyTrailsModalityBandwidths))
	}
	for index, estimate := range trails[0].modalityEstimates {
		if estimate.BandwidthPercentagePoints != frequencyTrailsModalityBandwidths[index] {
			t.Errorf("sensitivity bandwidth[%d] = %g, want %g", index, estimate.BandwidthPercentagePoints, frequencyTrailsModalityBandwidths[index])
		}
	}
	if trails[0].result.Distribution == nil || trails[0].result.Distribution.SampleCount != 2 {
		t.Fatalf("report distribution = %+v, want active sample count 2", trails[0].result.Distribution)
	}
}

func TestFrequencyTrailOutlierExtendsSharedDomain(t *testing.T) {
	result := testFrequencyResult("java-9", []float64{5, 6, 7, 180}, "OOMKilled")
	trails, grid, domainMax, err := prepareFrequencyTrails([]fixtureResult{result})
	if err != nil {
		t.Fatal(err)
	}
	if domainMax != 180 || grid[len(grid)-1] != 180 {
		t.Fatalf("extended domain = %.1f ending at %.1f; want 180", domainMax, grid[len(grid)-1])
	}
	encoded, err := renderFrequencyTrails([]fixtureResult{result})
	if err != nil {
		t.Fatal(err)
	}
	if err := validateSVG(encoded); err != nil {
		t.Fatal(err)
	}
	foundDomain := false
	foundOutlierTrail := false
	decoder := xml.NewDecoder(bytes.NewReader(encoded))
	for {
		token, err := decoder.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		start, ok := token.(xml.StartElement)
		if !ok {
			continue
		}
		attributes := make(map[string]string, len(start.Attr))
		for _, attribute := range start.Attr {
			attributes[attribute.Name.Local] = attribute.Value
		}
		if attributes["class"] == "trail-baseline" && attributes["data-domain-max-percent"] == "180.000" {
			foundDomain = true
		}
		if attributes["class"] == "memory-cost-trail" && attributes["data-domain-max-percent"] == "180.000" {
			if err := assertTrailPathBounds(attributes["d"], frequencyTrailsLeft,
				frequencyTrailsWidth-frequencyTrailsRight); err != nil {
				t.Error(err)
			}
			foundOutlierTrail = true
		}
	}
	if !foundDomain || !foundOutlierTrail {
		t.Fatalf("outlier domain was not retained: baseline=%t trail=%t", foundDomain, foundOutlierTrail)
	}
	if len(trails) != 1 {
		t.Fatalf("prepared trails = %d, want one", len(trails))
	}
}

func assertTrailPathBounds(path string, left, right float64) error {
	fields := strings.Fields(path)
	for index := 0; index < len(fields); {
		command := fields[index]
		if command == "Z" {
			index++
			continue
		}
		if (command != "M" && command != "L") || index+2 >= len(fields) {
			return fmt.Errorf("invalid trail path command near %q", command)
		}
		x, err := strconv.ParseFloat(fields[index+1], 64)
		if err != nil {
			return err
		}
		y, err := strconv.ParseFloat(fields[index+2], 64)
		if err != nil {
			return err
		}
		if x < left || x > right || y < 0 || y > frequencyTrailsHeight {
			return fmt.Errorf("trail path coordinate (%.3f, %.3f) is outside the viewBox", x, y)
		}
		index += 3
	}
	return nil
}
