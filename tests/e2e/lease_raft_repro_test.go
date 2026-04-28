// Copyright 2026 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build !cluster_proxy

package e2e

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/pkg/v3/stringutil"
	"go.etcd.io/etcd/tests/v3/framework/e2e"
	"golang.org/x/sync/errgroup"
)

// TestLeaseChurnLeaderMoveRepro is a local reproducer for the pattern where
// high lease grant/revoke churn plus leader changes amplifies backend commits
// and transaction latency without saturating disk or network throughput.
//
// It is intentionally skipped by default because the expected signal depends on
// local machine speed. Run it explicitly with:
//
//	ETCD_E2E_REPRO_LEASE_RAFT=1 go test ./tests/e2e -run TestLeaseChurnLeaderMoveRepro -count=1 -v
func TestLeaseChurnLeaderMoveRepro(t *testing.T) {
	if os.Getenv("ETCD_E2E_REPRO_LEASE_RAFT") != "1" {
		t.Skip("set ETCD_E2E_REPRO_LEASE_RAFT=1 to run the local lease/raft reproducer")
	}
	e2e.BeforeTest(t)

	activeLeases := envInt("ETCD_E2E_REPRO_ACTIVE_LEASES", 1500)
	churnWorkers := envInt("ETCD_E2E_REPRO_CHURN_WORKERS", 8)
	moveRounds := envInt("ETCD_E2E_REPRO_MOVE_ROUNDS", 8)
	payloadBytes := envInt("ETCD_E2E_REPRO_PAYLOAD_BYTES", 4096)
	warmTTL := int64(envInt("ETCD_E2E_REPRO_WARM_TTL", 120))
	churnTTL := int64(envInt("ETCD_E2E_REPRO_CHURN_TTL", 30))
	revokeLeases := envBool("ETCD_E2E_REPRO_REVOKE", true)

	ctx := context.Background()
	clus, err := e2e.NewEtcdProcessCluster(t, &e2e.EtcdProcessClusterConfig{
		ClusterSize:      3,
		MetricsURLScheme: "http",
		SnapshotCount:    10000,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, clus.Close()) })

	cli := newClient(t, clus.EndpointsGRPC(), e2e.ClientNonTLS, false)

	t.Logf("warming %d active leases with %d-byte values", activeLeases, payloadBytes)
	for i := 0; i < activeLeases; i++ {
		opCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		leaseResp, gerr := cli.Grant(opCtx, warmTTL)
		cancel()
		require.NoError(t, gerr)

		opCtx, cancel = context.WithTimeout(ctx, 10*time.Second)
		_, perr := cli.Put(opCtx, fmt.Sprintf("warm-lease-key-%06d", i), stringutil.RandString(uint(payloadBytes)), clientv3.WithLease(leaseResp.ID))
		cancel()
		require.NoError(t, perr)
	}

	before := scrapeClusterMetrics(t, clus, reproMetricNames)
	t.Logf("metrics before churn: %s", before.format())

	stopc := make(chan struct{})
	var latMu sync.Mutex
	var latencies []time.Duration
	recordLatency := func(d time.Duration) {
		latMu.Lock()
		latencies = append(latencies, d)
		latMu.Unlock()
	}

	g, gctx := errgroup.WithContext(ctx)
	for worker := 0; worker < churnWorkers; worker++ {
		worker := worker
		g.Go(func() error {
			return runLeaseChurn(gctx, cli, worker, churnTTL, payloadBytes, revokeLeases, stopc)
		})
	}
	g.Go(func() error {
		return runTxnProbe(gctx, cli, stopc, recordLatency)
	})

	t.Logf("moving leadership %d times while lease churn is active; revoke=%t", moveRounds, revokeLeases)
	moveErrors := 0
	for i := 0; i < moveRounds; i++ {
		if err := moveLeaderOnce(ctx, t, clus, cli); err != nil {
			moveErrors++
			t.Logf("move leader attempt %d/%d failed: %v", i+1, moveRounds, err)
		}
		time.Sleep(500 * time.Millisecond)
	}

	close(stopc)
	if err := g.Wait(); err != nil {
		t.Logf("workload stopped with error: %v", err)
	}

	after := scrapeClusterMetrics(t, clus, reproMetricNames)
	delta := after.subtract(before)
	t.Logf("metrics after churn: %s", after.format())
	t.Logf("metrics delta: %s", delta.format())
	t.Logf("derived metrics: %s", formatDerivedMetrics(delta, after))
	t.Logf("txn probe latency: %s", summarizeDurations(latencies))
	t.Logf("move leader errors: %d/%d", moveErrors, moveRounds)

	require.Greater(t, delta["etcd_debugging_lease_granted_total"], float64(churnWorkers), "lease churn did not execute enough grant operations")
	if revokeLeases {
		require.Greater(t, delta["etcd_debugging_lease_revoked_total"], float64(churnWorkers), "lease churn did not execute enough revoke operations")
	} else {
		require.Equal(t, float64(0), delta["etcd_debugging_lease_revoked_total"], "lease revoke was disabled but revoke operations were observed")
	}
	require.Greater(t, len(latencies), 0, "txn probe did not collect any latencies")
}

var reproMetricNames = []string{
	"etcd_debugging_lease_granted_total",
	"etcd_debugging_lease_revoked_total",
	"etcd_debugging_mvcc_total_put_size_in_bytes",
	"etcd_mvcc_put_total",
	"etcd_mvcc_delete_total",
	"etcd_mvcc_txn_total",
	"etcd_server_leader_changes_seen_total",
	"etcd_server_proposals_committed_total",
	"etcd_server_proposals_applied_total",
	"etcd_network_peer_round_trip_time_seconds_sum",
	"etcd_network_peer_round_trip_time_seconds_count",
	"etcd_network_peer_sent_failures_total",
	"etcd_network_peer_received_failures_total",
	"go_gc_duration_seconds_sum",
	"go_gc_duration_seconds_count",
	"go_goroutines",
	"go_memstats_heap_alloc_bytes",
	"go_memstats_heap_inuse_bytes",
	"go_memstats_gc_cpu_fraction",
	"process_cpu_seconds_total",
}

type metricSnapshot map[string]float64

func (m metricSnapshot) subtract(prev metricSnapshot) metricSnapshot {
	out := make(metricSnapshot, len(m))
	for k, v := range m {
		out[k] = v - prev[k]
	}
	return out
}

func (m metricSnapshot) format() string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%.0f", k, m[k]))
	}
	return strings.Join(parts, " ")
}

func formatDerivedMetrics(delta, after metricSnapshot) string {
	parts := make([]string, 0, 8)

	rttSamples := delta["etcd_network_peer_round_trip_time_seconds_count"]
	if rttSamples > 0 {
		parts = append(parts, fmt.Sprintf("peer_rtt_samples=%.0f peer_rtt_avg=%s",
			rttSamples,
			durationFromSeconds(delta["etcd_network_peer_round_trip_time_seconds_sum"]/rttSamples),
		))
	} else {
		parts = append(parts, "peer_rtt_samples=0")
	}

	gcSamples := delta["go_gc_duration_seconds_count"]
	if gcSamples > 0 {
		parts = append(parts, fmt.Sprintf("gc_pause_samples=%.0f gc_pause_avg=%s",
			gcSamples,
			durationFromSeconds(delta["go_gc_duration_seconds_sum"]/gcSamples),
		))
	} else {
		parts = append(parts, "gc_pause_samples=0")
	}

	parts = append(parts,
		fmt.Sprintf("process_cpu_delta=%.3fs", delta["process_cpu_seconds_total"]),
		fmt.Sprintf("goroutines_after=%.0f", after["go_goroutines"]),
		fmt.Sprintf("heap_alloc_after_bytes=%.0f", after["go_memstats_heap_alloc_bytes"]),
		fmt.Sprintf("heap_inuse_after_bytes=%.0f", after["go_memstats_heap_inuse_bytes"]),
		fmt.Sprintf("gc_cpu_fraction_after=%.6f", after["go_memstats_gc_cpu_fraction"]),
		fmt.Sprintf("peer_sent_failures_delta=%.0f", delta["etcd_network_peer_sent_failures_total"]),
		fmt.Sprintf("peer_received_failures_delta=%.0f", delta["etcd_network_peer_received_failures_total"]),
	)
	return strings.Join(parts, " ")
}

func durationFromSeconds(v float64) time.Duration {
	if v <= 0 {
		return 0
	}
	return time.Duration(v * float64(time.Second))
}

func runLeaseChurn(ctx context.Context, cli *clientv3.Client, worker int, ttl int64, payloadBytes int, revokeLeases bool, stopc <-chan struct{}) error {
	rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(worker)))
	for i := 0; ; i++ {
		select {
		case <-stopc:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		key := fmt.Sprintf("churn/%02d/%08d", worker, i)
		opCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		leaseResp, err := cli.Grant(opCtx, ttl)
		cancel()
		if err != nil {
			if isStopped(stopc) {
				return nil
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			time.Sleep(50 * time.Millisecond)
			continue
		}

		opCtx, cancel = context.WithTimeout(ctx, 10*time.Second)
		_, err = cli.Put(opCtx, key, stringutil.RandString(uint(payloadBytes+rng.Intn(payloadBytes+1))), clientv3.WithLease(leaseResp.ID))
		cancel()
		if err != nil {
			if isStopped(stopc) {
				return nil
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			time.Sleep(50 * time.Millisecond)
			continue
		}
		if !revokeLeases {
			continue
		}

		opCtx, cancel = context.WithTimeout(ctx, 10*time.Second)
		_, err = cli.Revoke(opCtx, leaseResp.ID)
		cancel()
		if err != nil {
			if isStopped(stopc) {
				return nil
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			time.Sleep(50 * time.Millisecond)
			continue
		}
	}
}

func runTxnProbe(ctx context.Context, cli *clientv3.Client, stopc <-chan struct{}, record func(time.Duration)) error {
	for i := 0; ; i++ {
		select {
		case <-stopc:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		opCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		start := time.Now()
		_, err := cli.Txn(opCtx).
			If(clientv3.Compare(clientv3.CreateRevision("txn-probe-key"), "=", 0)).
			Then(clientv3.OpPut("txn-probe-key", fmt.Sprintf("%d", i))).
			Else(clientv3.OpPut("txn-probe-key", fmt.Sprintf("%d", i))).
			Commit()
		record(time.Since(start))
		cancel()
		if err != nil {
			if isStopped(stopc) {
				return nil
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			time.Sleep(50 * time.Millisecond)
			continue
		}
	}
}

func isStopped(stopc <-chan struct{}) bool {
	select {
	case <-stopc:
		return true
	default:
		return false
	}
}

func moveLeaderOnce(ctx context.Context, t *testing.T, clus *e2e.EtcdProcessCluster, cli *clientv3.Client) error {
	t.Helper()

	leaderIdx := clus.WaitLeader(t)
	leaderEndpoint := clus.Procs[leaderIdx].EndpointsGRPC()[0]
	statusCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	leaderStatus, err := cli.Status(statusCtx, leaderEndpoint)
	cancel()
	if err != nil {
		return err
	}

	for i, proc := range clus.Procs {
		if i == leaderIdx {
			continue
		}
		endpoint := proc.EndpointsGRPC()[0]
		statusCtx, cancel = context.WithTimeout(ctx, 5*time.Second)
		transfereeStatus, serr := cli.Status(statusCtx, endpoint)
		cancel()
		if serr != nil {
			continue
		}

		leaderCli := newClient(t, []string{leaderEndpoint}, e2e.ClientNonTLS, false)
		moveCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		_, err = leaderCli.MoveLeader(moveCtx, transfereeStatus.Header.MemberId)
		cancel()
		if err != nil {
			return err
		}
		t.Logf("moved leader from %x to %x", leaderStatus.Header.MemberId, transfereeStatus.Header.MemberId)
		clus.WaitLeader(t)
		return nil
	}
	return fmt.Errorf("no transferee found for leader %x", leaderStatus.Header.MemberId)
}

func scrapeClusterMetrics(t *testing.T, clus *e2e.EtcdProcessCluster, names []string) metricSnapshot {
	t.Helper()
	out := make(metricSnapshot, len(names))
	for _, proc := range clus.Procs {
		for _, endpoint := range proc.EndpointsMetrics() {
			if endpoint == "" {
				continue
			}
			body := getMetricsBody(t, endpoint)
			addMetrics(out, body, names)
		}
	}
	return out
}

func getMetricsBody(t *testing.T, endpoint string) string {
	t.Helper()
	client := http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(strings.TrimRight(endpoint, "/") + "/metrics")
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return string(b)
}

func addMetrics(out metricSnapshot, body string, names []string) {
	nameSet := make(map[string]struct{}, len(names))
	for _, name := range names {
		nameSet[name] = struct{}{}
	}

	scanner := bufio.NewScanner(strings.NewReader(body))
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		name := fields[0]
		if idx := strings.IndexByte(name, '{'); idx >= 0 {
			name = name[:idx]
		}
		if _, ok := nameSet[name]; !ok {
			continue
		}
		v, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			continue
		}
		out[name] += v
	}
}

func summarizeDurations(ds []time.Duration) string {
	if len(ds) == 0 {
		return "no samples"
	}
	cp := append([]time.Duration(nil), ds...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	percentile := func(p float64) time.Duration {
		idx := int(float64(len(cp)-1) * p)
		return cp[idx]
	}
	return fmt.Sprintf("samples=%d min=%s p50=%s p95=%s p99=%s max=%s",
		len(cp), cp[0], percentile(0.50), percentile(0.95), percentile(0.99), cp[len(cp)-1])
}

func envInt(name string, def int) int {
	raw := os.Getenv(name)
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return def
	}
	return v
}

func envBool(name string, def bool) bool {
	raw := strings.TrimSpace(strings.ToLower(os.Getenv(name)))
	if raw == "" {
		return def
	}
	switch raw {
	case "1", "true", "t", "yes", "y", "on":
		return true
	case "0", "false", "f", "no", "n", "off":
		return false
	default:
		return def
	}
}
