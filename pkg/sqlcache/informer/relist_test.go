package informer

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/rancher/steve/pkg/sqlcache/db"
	"github.com/rancher/steve/pkg/sqlcache/encryption"
	"github.com/rancher/steve/pkg/sqlcache/store"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"
)

// TestRelistAfterWatchError exercises the path the user actually hits in
// rancher/rancher#55228: the reflector's watch dies, the reflector re-lists
// from a source whose contents have changed during the gap, and steve's
// SQLite cache must end up reflecting the new state.
//
// This is a behavioral test, deliberately not pinned to any particular
// client-go FIFO. On client-go v0.34/v0.35 (DeltaFIFO) the deletion travels
// through processDeltas → Store.Delete(DeletedFinalStateUnknown). On v0.36+
// with AtomicFIFO it travels through processReplacedAllInfo → Store.Replace.
// The assertion is the same either way: rows that vanished from the source
// must vanish from SQLite.
func TestRelistAfterWatchError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	gvk := schema.GroupVersionKind{Group: "fruits.cattle.io", Version: "v1", Kind: "Banana"}

	bananaA := makeRelistBanana("a", "10")
	bananaB := makeRelistBanana("b", "20")

	src := newRelistSource(gvk)
	src.setItems([]*unstructured.Unstructured{bananaA, bananaB})

	m, err := encryption.NewManager()
	require.NoError(t, err)
	dbClient, dbPath, err := db.NewClient(ctx, nil, m, m, true)
	require.NoError(t, err)
	defer cleanTempFiles(dbPath)

	example := &unstructured.Unstructured{}
	example.SetGroupVersionKind(gvk)
	s, err := store.NewStore(
		ctx, example, cache.DeletionHandlingMetaNamespaceKeyFunc,
		dbClient, false, gvk, informerNameFromGVK(gvk), nil, nil,
	)
	require.NoError(t, err)

	loi, err := NewListOptionIndexer(ctx, s, ListOptionIndexerOptions{
		IsNamespaced: false,
		GCKeepCount:  1000,
	})
	require.NoError(t, err)

	sii := cache.NewSharedIndexInformer(
		&noWatchListListWatcher{ListWatch: src.listWatch()},
		example,
		0, // resyncPeriod
		cache.Indexers{},
	)
	UnsafeSet(sii, "indexer", loi)

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	go sii.RunWithContext(runCtx)
	require.True(t, cache.WaitForCacheSync(runCtx.Done(), sii.HasSynced), "informer never synced")

	// Both Bananas land in SQLite after the initial list.
	require.Eventually(t, func() bool {
		_, exA, _ := sii.GetStore().GetByKey("a")
		_, exB, _ := sii.GetStore().GetByKey("b")
		return exA && exB
	}, 5*time.Second, 50*time.Millisecond, "Bananas never landed in SQLite")

	// Simulate "B was deleted while the watch was down": remove B from the
	// source, then close the watch with an error to force the reflector to
	// abandon ListAndWatch and re-list from scratch.
	src.setItems([]*unstructured.Unstructured{bananaA})
	require.Eventually(t, func() bool {
		return src.currentWatcher() != nil
	}, 2*time.Second, 50*time.Millisecond, "reflector never opened a watch")
	src.currentWatcher().Error(&metav1.Status{
		Status:  metav1.StatusFailure,
		Reason:  metav1.StatusReasonGone,
		Code:    410,
		Message: "test-induced watch close",
	})

	// After the re-list, A must still be present and B must be gone.
	require.Eventually(t, func() bool {
		_, exA, errA := sii.GetStore().GetByKey("a")
		_, exB, errB := sii.GetStore().GetByKey("b")
		return errA == nil && errB == nil && exA && !exB
	}, 10*time.Second, 100*time.Millisecond,
		"SQLite cache not reconciled after watch-error + re-list (B should be gone, A should remain)")
}

// relistSource is a test list/watch source that lets the test control both
// the contents returned by List and the active watcher returned by Watch.
type relistSource struct {
	gvk schema.GroupVersionKind

	mu           sync.Mutex
	items        []*unstructured.Unstructured
	rv           int
	collectionRV string
	watcher      *watch.FakeWatcher
}

func newRelistSource(gvk schema.GroupVersionKind) *relistSource {
	return &relistSource{gvk: gvk}
}

func (s *relistSource) setItems(items []*unstructured.Unstructured) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items = items
}

func (s *relistSource) setCollectionRV(rv string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.collectionRV = rv
}

func (s *relistSource) nextRVLocked() string {
	if s.collectionRV != "" {
		return s.collectionRV
	}
	s.rv++
	return strconv.Itoa(s.rv)
}

func (s *relistSource) currentWatcher() *watch.FakeWatcher {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.watcher
}

func (s *relistSource) listWatch() *cache.ListWatch {
	return &cache.ListWatch{
		ListFunc: func(_ metav1.ListOptions) (runtime.Object, error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			list := &unstructured.UnstructuredList{}
			list.SetGroupVersionKind(schema.GroupVersionKind{
				Group:   s.gvk.Group,
				Version: s.gvk.Version,
				Kind:    s.gvk.Kind + "List",
			})
			list.SetResourceVersion(s.nextRVLocked())
			for _, it := range s.items {
				list.Items = append(list.Items, *it.DeepCopy())
			}
			return list, nil
		},
		WatchFunc: func(opts metav1.ListOptions) (watch.Interface, error) {
			s.mu.Lock()
			items := make([]*unstructured.Unstructured, len(s.items))
			for i, it := range s.items {
				items[i] = it.DeepCopy()
			}
			rv := s.nextRVLocked()
			w := watch.NewFakeWithChanSize(len(items)+2, false)
			s.watcher = w
			s.mu.Unlock()

			if opts.SendInitialEvents != nil && *opts.SendInitialEvents {
				for _, it := range items {
					w.Add(it)
				}
				bm := &unstructured.Unstructured{}
				bm.SetGroupVersionKind(s.gvk)
				bm.SetResourceVersion(rv)
				bm.SetAnnotations(map[string]string{
					metav1.InitialEventsAnnotationKey: "true",
				})
				w.Action(watch.Bookmark, bm)
			}
			return w, nil
		},
	}
}

func TestRelistMonotonicWatchRevisions(t *testing.T) {
	for _, tc := range []struct {
		name      string
		watchList bool
	}{
		{name: "ListFunc", watchList: false},
		{name: "WatchList", watchList: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			gvk := schema.GroupVersionKind{Group: "fruits.cattle.io", Version: "v1", Kind: "Banana"}
			src := newRelistSource(gvk)
			src.setCollectionRV("2278")
			src.setItems([]*unstructured.Unstructured{
				makeRelistBanana("old-b", "1836"),
				makeRelistBanana("cur", "2278"),
				makeRelistBanana("old-a", "120"),
			})

			m, err := encryption.NewManager()
			require.NoError(t, err)
			dbClient, dbPath, err := db.NewClient(ctx, nil, m, m, true)
			require.NoError(t, err)
			defer cleanTempFiles(dbPath)

			example := &unstructured.Unstructured{}
			example.SetGroupVersionKind(gvk)
			s, err := store.NewStore(
				ctx, example, cache.DeletionHandlingMetaNamespaceKeyFunc,
				dbClient, false, gvk, informerNameFromGVK(gvk), nil, nil,
			)
			require.NoError(t, err)

			loi, err := NewListOptionIndexer(ctx, s, ListOptionIndexerOptions{
				IsNamespaced: false,
				GCKeepCount:  1000,
			})
			require.NoError(t, err)

			var lw cache.ListerWatcher = src.listWatch()
			if !tc.watchList {
				lw = &noWatchListListWatcher{ListWatch: src.listWatch()}
			}
			sii := cache.NewSharedIndexInformer(lw, example, 0, cache.Indexers{})
			UnsafeSet(sii, "indexer", loi)

			runCtx, cancelRun := context.WithCancel(ctx)
			defer cancelRun()
			go sii.RunWithContext(runCtx)
			require.True(t, cache.WaitForCacheSync(runCtx.Done(), sii.HasSynced), "informer never synced")
			require.Equal(t, []string{"2278"}, loi.GetLatestResourceVersion())

			// Open an active Watch starting at the current revision 2278.
			watchCtx, watchCancel := context.WithCancel(ctx)
			defer watchCancel()
			eventsCh := make(chan watch.Event, 16)
			errCh := make(chan error, 1)
			go func() {
				errCh <- loi.Watch(watchCtx, WatchOptions{ResourceVersion: "2278"}, eventsCh)
				close(eventsCh)
			}()
			time.Sleep(50 * time.Millisecond)

			// Update source with unchanged older objects (<= 2278) plus newer
			// objects (> 2278) in unsorted order, then expire the watch with 410.
			src.setCollectionRV("2531")
			src.setItems([]*unstructured.Unstructured{
				makeRelistBanana("new-b", "2531"),
				makeRelistBanana("old-b", "1836"),
				makeRelistBanana("new-a", "2280"),
				makeRelistBanana("old-a", "120"),
				makeRelistBanana("cur", "2278"),
			})
			require.Eventually(t, func() bool {
				return src.currentWatcher() != nil
			}, 2*time.Second, 50*time.Millisecond, "reflector never opened a watch")
			src.currentWatcher().Error(&metav1.Status{
				Status:  metav1.StatusFailure,
				Reason:  metav1.StatusReasonGone,
				Code:    410,
				Message: "test-induced watch expiration",
			})

			// The active watcher must observe strictly monotonically increasing
			// revisions > 2278 (2280 then 2531) and never receive 120, 1836, or 2278.
			var gotRVs []string
			for range 2 {
				select {
				case ev := <-eventsCh:
					gotRVs = append(gotRVs, ev.Object.(*unstructured.Unstructured).GetResourceVersion())
				case <-time.After(5 * time.Second):
					t.Fatalf("timed out waiting for relist watch events; got so far: %v", gotRVs)
				}
			}
			require.Equal(t, []string{"2280", "2531"}, gotRVs)

			select {
			case ev := <-eventsCh:
				t.Fatalf("unexpected extra event after relist: %s rv=%s", ev.Type, ev.Object.(*unstructured.Unstructured).GetResourceVersion())
			case <-time.After(200 * time.Millisecond):
			}

			// All 5 objects must be present in the SQLite store.
			require.Eventually(t, func() bool {
				return len(sii.GetStore().ListKeys()) == 5
			}, 5*time.Second, 50*time.Millisecond)

			watchCancel()
			require.NoError(t, <-errCh)
		})
	}
}

func makeRelistBanana(name, rv string) *unstructured.Unstructured {
	return &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "fruits.cattle.io/v1",
			"kind":       "Banana",
			"metadata": map[string]any{
				"name":            name,
				"resourceVersion": rv,
			},
		},
	}
}
