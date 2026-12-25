package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rancher/steve/pkg/auth"
	"github.com/rancher/steve/pkg/server"
	"github.com/rancher/steve/pkg/sqlcache/informer/factory"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
)

var testdataRelistDir = filepath.Join("testdata", "relist")

// relistTestConfig is the header of a relist .test.yaml file. It names the
// resource whose relist is under test (used for a direct apiserver list) and
// the steve list path to query.
type relistTestConfig struct {
	ListPath string `yaml:"listPath"`
	Group    string `yaml:"group"`
	Version  string `yaml:"version"`
	Resource string `yaml:"resource"`
}

// TestRelistRevisionConsistency is an end-to-end regression test for
// rancher/rancher#56187. During its initial full relist (Store.Replace), the
// sqlite (vai) cache re-adds every object. The buggy version iterated a map to
// do so, leaving the cache's advertised revision at an arbitrary per-object
// revision at or below the real collection revision. A later list supplying a
// valid, higher revision then failed checkRevision with "unknown revision"
// (HTTP 400) and never recovered.
//
// Each scenario's objects live in testdata/relist/*.test.yaml. The fixtures
// include an unrelated trailing write so the collection revision the informer
// syncs at is strictly greater than every target object's revision, which makes
// the bug deterministic.
func (i *IntegrationSuite) TestRelistRevisionConsistency() {
	ctx := i.T().Context()

	matches, err := filepath.Glob(filepath.Join(testdataRelistDir, "*.test.yaml"))
	i.Require().NoError(err)

	for _, match := range matches {
		name := strings.TrimSuffix(filepath.Base(match), ".test.yaml")
		i.Run(name, func() {
			i.testRelistScenario(ctx, match)
		})
	}
}

func (i *IntegrationSuite) testRelistScenario(ctx context.Context, scenarioFile string) {
	var cfg relistTestConfig
	gvrs := make(map[k8sschema.GroupVersionResource]struct{})
	i.doManifestWithHeader(ctx, scenarioFile,
		func(_ context.Context, header map[string]any) error {
			return mapToObj(header, &cfg)
		},
		func(ctx context.Context, obj *unstructured.Unstructured, gvr k8sschema.GroupVersionResource) error {
			gvrs[gvr] = struct{}{}
			return i.doApply(ctx, obj, gvr)
		},
	)
	defer i.doManifestReversed(ctx, scenarioFile, i.doDelete)

	targetGVR := k8sschema.GroupVersionResource{Group: cfg.Group, Version: cfg.Version, Resource: cfg.Resource}

	// Read the collection revision straight from the apiserver *before* steve
	// lists the type. Because the fixtures include a trailing unrelated write,
	// this revision is strictly greater than every target object's own revision.
	// Capturing it before steve starts guarantees steve's own relist syncs at a
	// revision at or above it.
	targetList, err := i.client.Resource(targetGVR).List(ctx, metav1.ListOptions{})
	i.Require().NoError(err)
	collectionRV := targetList.GetResourceVersion()
	wantCount := len(targetList.Items)

	steveHandler, err := server.New(ctx, i.restCfg, &server.Options{
		SQLCacheFactoryOptions: factory.CacheFactoryOptions{
			GCInterval:  15 * time.Minute,
			GCKeepCount: 1000,
			UseTempDir:  true,
		},
	})
	i.Require().NoError(err)

	httpServer := httptest.NewServer(steveHandler)
	defer httpServer.Close()

	baseURL := httpServer.URL
	for gvr := range gvrs {
		i.waitForSchema(baseURL, gvr)
	}
	defer i.maybeStopAndDebug(baseURL)

	// The first list triggers the informer's initial relist (Store.Replace).
	// Wait until every fixture is visible so the sync has completed, then read
	// the advertised revision.
	var advertisedRV string
	i.Require().Eventually(func() bool {
		data, rv := i.steveList(ctx, baseURL, cfg.ListPath, "")
		if len(data) < wantCount {
			return false
		}
		advertisedRV = rv
		return true
	}, 20*time.Second, 200*time.Millisecond, "informer never finished its initial relist")

	// (1) The advertised revision must be the collection revision from the
	// relist, not an arbitrary per-object revision below it.
	i.Require().GreaterOrEqual(mustAtoi(i.T(), advertisedRV), mustAtoi(i.T(), collectionRV),
		"advertised list revision %s must be >= the collection revision %s", advertisedRV, collectionRV)

	// (2) A list supplying the collection revision must succeed rather than fail
	// with "unknown revision". Before the fix the cache advertised a lower
	// revision, so checkRevision rejected this valid, higher revision with 400.
	status, body := i.steveGet(ctx, fmt.Sprintf("%s/v1/%s?revision=%s", baseURL, cfg.ListPath, collectionRV), "")
	i.Require().Equal(http.StatusOK, status,
		"list at the collection revision %s must not return unknown revision; body: %s", collectionRV, body)
}

// steveList GETs a steve list and returns its data and advertised revision.
func (i *IntegrationSuite) steveList(ctx context.Context, baseURL, listPath, user string) ([]map[string]any, string) {
	status, body := i.steveGet(ctx, fmt.Sprintf("%s/v1/%s", baseURL, listPath), user)
	i.Require().Equal(http.StatusOK, status, "listing %s; body: %s", listPath, body)
	var parsed struct {
		Data     []map[string]any `json:"data"`
		Revision string           `json:"revision"`
	}
	i.Require().NoError(json.Unmarshal([]byte(body), &parsed))
	return parsed.Data, parsed.Revision
}

func (i *IntegrationSuite) steveGet(ctx context.Context, url, user string) (int, string) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	i.Require().NoError(err)
	if user != "" {
		req.Header.Set("Impersonate-User", user)
	}
	resp, err := http.DefaultClient.Do(req)
	i.Require().NoError(err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	i.Require().NoError(err)
	return resp.StatusCode, string(body)
}

func mustAtoi(t interface{ Fatalf(string, ...any) }, s string) int64 {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		t.Fatalf("resourceVersion %q is not numeric: %v", s, err)
	}
	return n
}

// TestRelistMonotonicResourceChanges reproduces the QA proxy scenario for
// rancher/rancher#56187 end-to-end against a real apiserver:
//   - An active /v1/subscribe (mode: "resource.changes") subscription observes
//     revision N while older unchanged Deployments exist in the cluster.
//   - The upstream apps/v1 Deployment watch is held, a batch of Deployments is
//     mutated, and the watch is expired with 410 Gone, forcing a full WatchList
//     relist (temporaryStore.List() -> Store.Replace).
//   - Every subsequent resource.changes frame must carry a monotonically
//     non-decreasing revision >= N, every GET ?revision=<rv> must return 200 OK,
//     and zero resource.stop / resource.error frames may occur.
func (i *IntegrationSuite) TestRelistMonotonicResourceChanges() {
	ctx, cancel := context.WithTimeout(i.T().Context(), 90*time.Second)
	defer cancel()

	nsGVR := k8sschema.GroupVersionResource{Version: "v1", Resource: "namespaces"}
	depGVR := k8sschema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}

	nsName := fmt.Sprintf("relist-monotonic-%d", time.Now().UnixNano()%1_000_000)
	_, err := i.client.Resource(nsGVR).Create(ctx, &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Namespace",
			"metadata":   map[string]any{"name": nsName},
		},
	}, metav1.CreateOptions{})
	i.Require().NoError(err)
	defer func() {
		_ = i.client.Resource(nsGVR).Delete(context.Background(), nsName, metav1.DeleteOptions{})
	}()

	watchCtrl := newWatchController("/apis/apps/v1/deployments")
	restCfg := rest.CopyConfig(i.restCfg)
	restCfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		return &watchControlTransport{base: rt, ctrl: watchCtrl}
	}

	authMiddleware := auth.ToMiddleware(auth.AuthenticatorFunc(auth.AlwaysAdmin))
	steveHandler, err := server.New(ctx, restCfg, &server.Options{
		SQLCacheFactoryOptions: factory.CacheFactoryOptions{
			GCInterval:  15 * time.Minute,
			GCKeepCount: 1000,
			UseTempDir:  true,
		},
		AuthMiddleware: authMiddleware,
	})
	i.Require().NoError(err)

	httpServer := httptest.NewServer(steveHandler)
	defer httpServer.Close()

	baseURL := httpServer.URL
	i.waitForSchema(baseURL, depGVR)
	defer i.maybeStopAndDebug(baseURL)

	// Wait for the initial SchemaTracker.OnSchemas pass (specifically the slow
	// Reset(namespaceGVK) -> initializeNamespaceCache) to finish before creating
	// the deployments informer and opening watches; otherwise OnSchemas can reset
	// apps.deployment right after our subscriptions start and emit resource.stop.
	i.steveList(ctx, baseURL, "namespaces", "")

	const totalDeps = 20
	const mutatedIdx = totalDeps - 1
	for idx := range totalDeps {
		dep := &unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": "apps/v1",
				"kind":       "Deployment",
				"metadata": map[string]any{
					"name":      fmt.Sprintf("dep-%d", idx),
					"namespace": nsName,
					"labels":    map[string]any{"step": "init"},
				},
				"spec": map[string]any{
					"replicas": int64(0),
					"selector": map[string]any{
						"matchLabels": map[string]any{"app": fmt.Sprintf("dep-%d", idx)},
					},
					"template": map[string]any{
						"metadata": map[string]any{
							"labels": map[string]any{"app": fmt.Sprintf("dep-%d", idx)},
						},
						"spec": map[string]any{
							"containers": []any{
								map[string]any{
									"name":  "pause",
									"image": "registry.k8s.io/pause:3.9",
								},
							},
						},
					},
				},
			},
		}
		_, err := i.client.Resource(depGVR).Namespace(nsName).Create(ctx, dep, metav1.CreateOptions{})
		i.Require().NoError(err)
	}

	// Trigger the initial informer sync and wait until all test Deployments are cached.
	var initialRV string
	i.Require().Eventually(func() bool {
		data, rv := i.steveList(ctx, baseURL, "apps.deployments", "")
		count := 0
		for _, item := range data {
			metaMap, _ := item["metadata"].(map[string]any)
			if metaMap != nil && metaMap["namespace"] == nsName {
				count++
			}
		}
		if count < totalDeps {
			return false
		}
		initialRV = rv
		return true
	}, 20*time.Second, 200*time.Millisecond, "deployments never finished initial sync")

	// Open /v1/subscribe with both mode: "resource.changes" (debounced UI path)
	// and default mode "" (raw watch path, which also catches stale relist
	// replay on older clusters that fall back from WatchList to ListFunc).
	wsURL := strings.Replace(baseURL, "http://", "ws://", 1) + "/v1/subscribe"
	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if resp != nil {
		defer resp.Body.Close()
	}
	i.Require().NoError(err)
	defer conn.Close()

	for _, payload := range []map[string]any{
		{
			"resourceType":    "apps.deployment",
			"resourceVersion": initialRV,
			"mode":            "resource.changes",
			"debounceMs":      150,
		},
		{
			"resourceType":    "apps.deployment",
			"resourceVersion": initialRV,
		},
	} {
		subPayload, err := json.Marshal(payload)
		i.Require().NoError(err)
		i.Require().NoError(conn.WriteMessage(websocket.TextMessage, subPayload))
	}

	type changesFrame struct {
		Name     string `json:"name"`
		Mode     string `json:"mode"`
		Revision string `json:"revision"`
		Data     struct {
			Metadata struct {
				ResourceVersion string `json:"resourceVersion"`
			} `json:"metadata"`
		} `json:"data"`
	}
	frames := make(chan changesFrame, 256)
	go func() {
		defer close(frames)
		for {
			var f changesFrame
			if err := conn.ReadJSON(&f); err != nil {
				return
			}
			frames <- f
		}
	}()

	// Wait for resource.start on both subscriptions.
	func() {
		started := 0
		deadline := time.After(10 * time.Second)
		for started < 2 {
			select {
			case f, ok := <-frames:
				i.Require().True(ok, "subscribe stream closed before resource.start")
				if f.Name == "resource.start" {
					started++
				}
			case <-deadline:
				i.Require().FailNow("timed out waiting for resource.start")
			}
		}
	}()

	patchDep := func(idx int, step string) int64 {
		patch := fmt.Appendf(nil, `{"metadata":{"labels":{"step":%q}}}`, step)
		updated, err := i.client.Resource(depGVR).Namespace(nsName).Patch(
			ctx, fmt.Sprintf("dep-%d", idx), types.MergePatchType, patch, metav1.PatchOptions{},
		)
		i.Require().NoError(err)
		return mustAtoi(i.T(), updated.GetResourceVersion())
	}

	// Mutate dep-19 several times to establish revision N well above dep-0..dep-18.
	var targetPreRelistRV int64
	for step := range 3 {
		targetPreRelistRV = patchDep(mutatedIdx, fmt.Sprintf("pre-%d", step))
	}

	var baselineRV int64
	func() {
		deadline := time.After(15 * time.Second)
		for baselineRV < targetPreRelistRV {
			select {
			case f, ok := <-frames:
				i.Require().True(ok, "subscribe stream closed before baseline revision")
				i.Require().NotEqual("resource.stop", f.Name, "unexpected resource.stop before relist")
				i.Require().NotEqual("resource.error", f.Name, "unexpected resource.error before relist")
				if f.Name == "resource.changes" && f.Revision != "" {
					rv := mustAtoi(i.T(), f.Revision)
					i.Require().GreaterOrEqual(rv, baselineRV, "revision regressed before relist")
					baselineRV = rv
				}
			case <-deadline:
				i.Require().FailNowf("timed out waiting for baseline revision", "got %d, want >= %d", baselineRV, targetPreRelistRV)
			}
		}
	}()

	// Verify all subsequent frames (both resource.changes and raw watch) have
	// strictly non-decreasing revisions >= prevRV, every GET ?revision=<rv>
	// returns 200 OK, and zero resource.stop / resource.error frames occur.
	prevRV := baselineRV
	prevRawRV := baselineRV
	for cycle := range 3 {
		i.Require().True(watchCtrl.hold(), "no active upstream deployment watch to hold (cycle %d)", cycle)

		postBatchRV := patchDep(mutatedIdx, fmt.Sprintf("post-relist-%d", cycle))

		relistsBefore := watchCtrl.relistCount()
		watchCtrl.expire()

		// Wait for the reflector to perform an actual full relist (LIST or
		// WatchList with sendInitialEvents=true) after receiving 410 Gone.
		i.Require().Eventually(func() bool {
			return watchCtrl.relistCount() > relistsBefore
		}, 15*time.Second, 100*time.Millisecond, "reflector did not perform a full relist after 410 Gone (cycle %d)", cycle)

		var observedRVs []int64
		deadline := time.After(20 * time.Second)
		for prevRV < postBatchRV || prevRawRV < postBatchRV {
			select {
			case f, ok := <-frames:
				i.Require().True(ok, "subscribe stream closed during relist (cycle %d)", cycle)
				i.Require().NotEqual("resource.stop", f.Name, "unexpected resource.stop during relist (cycle %d)", cycle)
				i.Require().NotEqual("resource.error", f.Name, "unexpected resource.error during relist (cycle %d)", cycle)
				if f.Name == "resource.changes" && f.Revision != "" {
					rv := mustAtoi(i.T(), f.Revision)
					i.Require().GreaterOrEqual(rv, prevRV,
						"resource.changes revision regressed across relist (cycle %d): got %d after %d (baseline %d)", cycle, rv, prevRV, baselineRV)
					status, body := i.steveGet(ctx, fmt.Sprintf("%s/v1/apps.deployments?revision=%d", baseURL, rv), "")
					i.Require().Equal(http.StatusOK, status, "GET ?revision=%d failed: %s", rv, body)
					prevRV = rv
					observedRVs = append(observedRVs, rv)
				} else if (f.Name == "resource.create" || f.Name == "resource.change") && f.Data.Metadata.ResourceVersion != "" {
					rv := mustAtoi(i.T(), f.Data.Metadata.ResourceVersion)
					i.Require().GreaterOrEqual(rv, prevRawRV,
						"raw watch (%s) resourceVersion regressed across relist (cycle %d): got %d after %d (baseline %d)", f.Name, cycle, rv, prevRawRV, baselineRV)
					prevRawRV = rv
				}
			case <-deadline:
				i.Require().FailNowf("timed out waiting for post-relist revision",
					"cycle %d: changes=%d raw=%d (observed %v), want >= %d", cycle, prevRV, prevRawRV, observedRVs, postBatchRV)
			}
		}
	}

	// Drain briefly to ensure no trailing backwards or error frames arrive.
	quietTimer := time.NewTimer(500 * time.Millisecond)
	defer quietTimer.Stop()
	for {
		select {
		case f, ok := <-frames:
			i.Require().True(ok, "subscribe stream closed unexpectedly")
			i.Require().NotEqual("resource.stop", f.Name, "unexpected trailing resource.stop")
			i.Require().NotEqual("resource.error", f.Name, "unexpected trailing resource.error")
			if f.Name == "resource.changes" && f.Revision != "" {
				rv := mustAtoi(i.T(), f.Revision)
				i.Require().GreaterOrEqual(rv, prevRV,
					"trailing resource.changes revision regressed: got %d after %d", rv, prevRV)
				status, body := i.steveGet(ctx, fmt.Sprintf("%s/v1/apps.deployments?revision=%d", baseURL, rv), "")
				i.Require().Equal(http.StatusOK, status, "GET ?revision=%d failed: %s", rv, body)
				prevRV = rv
			}
		case <-quietTimer.C:
			return
		}
	}
}

type watchController struct {
	targetPath string
	mu         sync.Mutex
	active     *controllableWatchBody
	failNext   bool
	relists    atomic.Int32
}

func newWatchController(targetPath string) *watchController {
	return &watchController{targetPath: targetPath}
}

func (c *watchController) setActive(b *controllableWatchBody) {
	c.mu.Lock()
	c.active = b
	c.mu.Unlock()
}

func (c *watchController) relistCount() int32 {
	return c.relists.Load()
}

func (c *watchController) hold() bool {
	c.mu.Lock()
	b := c.active
	c.mu.Unlock()
	if b == nil {
		return false
	}
	b.hold()
	return true
}

func (c *watchController) expire() {
	c.mu.Lock()
	b := c.active
	c.failNext = true
	c.mu.Unlock()
	if b != nil {
		b.expire()
	}
}

func (c *watchController) consumeFailNext() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failNext {
		c.failNext = false
		return true
	}
	return false
}

func (c *watchController) clearFailNext() {
	c.mu.Lock()
	c.failNext = false
	c.mu.Unlock()
}

type watchControlTransport struct {
	base http.RoundTripper
	ctrl *watchController
}

var httpGoneStatusBody = `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"too old resource version","reason":"Gone","code":410}`

func (t *watchControlTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// Target only Steve's SQL cache Table informer for the target resource.
	if req.URL.Path == t.ctrl.targetPath && strings.Contains(req.Header.Get("Accept"), "as=Table") {
		q := req.URL.Query()
		isWatch := q.Get("watch") == "true"
		isWatchList := isWatch && q.Get("sendInitialEvents") == "true"
		isFullList := !isWatch && q.Get("limit") != "1"

		if isWatch && !isWatchList && t.ctrl.consumeFailNext() {
			return &http.Response{
				StatusCode: http.StatusGone,
				Status:     "410 Gone",
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(httpGoneStatusBody)),
				Request:    req,
			}, nil
		}

		resp, err := t.base.RoundTrip(req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode == http.StatusOK {
			if isFullList || isWatchList {
				t.ctrl.relists.Add(1)
				t.ctrl.clearFailNext()
			}
			if isWatch {
				body := newControllableWatchBody(resp.Body)
				t.ctrl.setActive(body)
				resp.Body = body
			}
		}
		return resp, nil
	}
	return t.base.RoundTrip(req)
}

type watchChunk struct {
	data []byte
	err  error
}

type controllableWatchBody struct {
	underlying io.ReadCloser
	chunks     chan watchChunk

	holdOnce   sync.Once
	holdCh     chan struct{}
	expireOnce sync.Once
	expireCh   chan struct{}
	closeOnce  sync.Once
	closedCh   chan struct{}

	pending     []byte
	injectedErr bool
}

var watchGoneEventJSON = []byte(`{"type":"ERROR","object":{"kind":"Status","apiVersion":"v1","status":"Failure","message":"too old resource version","reason":"Gone","code":410}}` + "\n")

func newControllableWatchBody(underlying io.ReadCloser) *controllableWatchBody {
	b := &controllableWatchBody{
		underlying: underlying,
		chunks:     make(chan watchChunk),
		holdCh:     make(chan struct{}),
		expireCh:   make(chan struct{}),
		closedCh:   make(chan struct{}),
	}
	go b.pump()
	return b
}

func (b *controllableWatchBody) pump() {
	defer close(b.chunks)
	buf := make([]byte, 32*1024)
	for {
		n, err := b.underlying.Read(buf)
		var data []byte
		if n > 0 {
			data = make([]byte, n)
			copy(data, buf[:n])
		}
		select {
		case b.chunks <- watchChunk{data: data, err: err}:
		case <-b.expireCh:
			return
		case <-b.closedCh:
			return
		}
		if err != nil {
			return
		}
	}
}

func (b *controllableWatchBody) hold() {
	b.holdOnce.Do(func() { close(b.holdCh) })
}

func (b *controllableWatchBody) expire() {
	b.expireOnce.Do(func() {
		close(b.expireCh)
		_ = b.underlying.Close()
	})
}

func (b *controllableWatchBody) Read(p []byte) (int, error) {
	if len(b.pending) > 0 {
		n := copy(p, b.pending)
		b.pending = b.pending[n:]
		return n, nil
	}
	if b.injectedErr {
		return 0, io.EOF
	}

	// If held, wait until expired or closed.
	select {
	case <-b.holdCh:
		select {
		case <-b.expireCh:
			return b.deliverGone(p)
		case <-b.closedCh:
			return 0, io.EOF
		}
	default:
	}

	select {
	case <-b.expireCh:
		return b.deliverGone(p)
	case <-b.holdCh:
		select {
		case <-b.expireCh:
			return b.deliverGone(p)
		case <-b.closedCh:
			return 0, io.EOF
		}
	case <-b.closedCh:
		return 0, io.EOF
	case ch, ok := <-b.chunks:
		if !ok {
			return 0, io.EOF
		}
		if len(ch.data) > 0 {
			n := copy(p, ch.data)
			if n < len(ch.data) {
				b.pending = ch.data[n:]
				return n, nil
			}
			return n, ch.err
		}
		return 0, ch.err
	}
}

func (b *controllableWatchBody) deliverGone(p []byte) (int, error) {
	b.injectedErr = true
	n := copy(p, watchGoneEventJSON)
	if n < len(watchGoneEventJSON) {
		b.pending = watchGoneEventJSON[n:]
	}
	return n, nil
}

func (b *controllableWatchBody) Close() error {
	b.closeOnce.Do(func() { close(b.closedCh) })
	return b.underlying.Close()
}
