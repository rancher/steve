/*
Copyright 2023 SUSE LLC

Adapted from client-go, Copyright 2014 The Kubernetes Authors.
*/

package informer

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rancher/apiserver/pkg/types"
	"github.com/rancher/steve/pkg/sqlcache/db"
	"github.com/rancher/steve/pkg/sqlcache/encryption"
	"github.com/rancher/steve/pkg/sqlcache/store"

	"github.com/rancher/steve/pkg/sqlcache/partition"
	"github.com/rancher/steve/pkg/sqlcache/sqltypes"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"
)

var emptyNamespaceList = &unstructured.UnstructuredList{Object: map[string]any{"items": []any{}}, Items: []unstructured.Unstructured{}}

func makeListOptionIndexer(ctx context.Context, gvk schema.GroupVersionKind, opts ListOptionIndexerOptions, shouldEncrypt bool, nsList *unstructured.UnstructuredList) (*ListOptionIndexer, string, error) {
	m, err := encryption.NewManager()
	if err != nil {
		return nil, "", err
	}

	db, dbPath, err := db.NewClient(ctx, nil, m, m, true)
	if err != nil {
		return nil, "", err
	}
	// First create a namespace table so the projectsornamespaces query succeeds
	nsGVK := schema.GroupVersionKind{
		Group:   "",
		Version: "v1",
		Kind:    "Namespace",
	}
	example := &unstructured.Unstructured{}
	example.SetGroupVersionKind(nsGVK)
	name := informerNameFromGVK(nsGVK)
	s, err := store.NewStore(ctx, example, cache.DeletionHandlingMetaNamespaceKeyFunc, db, shouldEncrypt, nsGVK, name, nil, nil)
	if err != nil {
		return nil, "", err
	}
	ns_opts := ListOptionIndexerOptions{
		Fields:       map[string]IndexedField{},
		IsNamespaced: false,
	}
	listOptionIndexer, err := NewListOptionIndexer(ctx, s, ns_opts)
	if err != nil {
		return nil, "", err
	}
	if nsList != nil {
		for _, item := range nsList.Items {
			err = listOptionIndexer.Add(&item)
			if err != nil {
				return nil, "", err
			}
		}
	}

	example = &unstructured.Unstructured{}
	example.SetGroupVersionKind(gvk)
	name = informerNameFromGVK(gvk)

	s, err = store.NewStore(ctx, example, cache.DeletionHandlingMetaNamespaceKeyFunc, db, shouldEncrypt, gvk, name, nil, nil)
	if err != nil {
		return nil, "", err
	}
	if opts.IsNamespaced {
		idField := &JSONPathField{Path: []string{"id"}}
		if opts.Fields == nil {
			opts.Fields = map[string]IndexedField{idField.ColumnName(): idField}
		} else {
			opts.Fields[idField.ColumnName()] = idField
		}
	}

	listOptionIndexer, err = NewListOptionIndexer(ctx, s, opts)
	if err != nil {
		return nil, "", err
	}

	return listOptionIndexer, dbPath, nil
}

func cleanTempFiles(basePath string) {
	os.Remove(basePath)
	os.Remove(basePath + "-shm")
	os.Remove(basePath + "-wal")
}

func TestNewListOptionIndexer(t *testing.T) {
	type testCase struct {
		description string
		test        func(t *testing.T)
	}

	var tests []testCase
	tests = append(tests, testCase{description: "NewListOptionIndexer() with no errors returned, should return no error", test: func(t *testing.T) {
		ctrl := gomock.NewController(t)
		txClient := NewMockTxClient(ctrl)
		store := NewMockStore(ctrl)
		stmt := NewMockStmt(ctrl)
		field := &JSONPathField{Path: []string{"something"}, Type: "INT"}
		fields := map[string]IndexedField{field.ColumnName(): field}
		id := "somename"
		// logic for NewIndexer(), only interested in if this results in error or not
		store.EXPECT().GetName().Return(id).AnyTimes()
		txClient.EXPECT().Exec(gomock.Any()).Return(nil, nil)
		txClient.EXPECT().Exec(gomock.Any()).Return(nil, nil)
		txClient.EXPECT().Exec(gomock.Any()).Return(nil, nil)
		store.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txClient)
				if err != nil {
					t.Fail()
				}
			})
		store.EXPECT().RegisterAfterAdd(gomock.Any())
		store.EXPECT().RegisterAfterUpdate(gomock.Any())
		store.EXPECT().Prepare(gomock.Any()).Return(stmt, nil).AnyTimes()
		// end NewIndexer() logic

		store.EXPECT().RegisterAfterAdd(gomock.Any()).Times(3)
		store.EXPECT().RegisterAfterUpdate(gomock.Any()).Times(3)
		store.EXPECT().RegisterAfterDelete(gomock.Any()).Times(1)
		store.EXPECT().RegisterAfterDeleteAll(gomock.Any()).Times(2)
		store.EXPECT().RegisterBeforeDropAll(gomock.Any()).AnyTimes()

		// create field table - columns are now sorted alphabetically
		txClient.EXPECT().Exec(fmt.Sprintf(dropFieldsFmt, id)).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createFieldsTableFmt, id, id, `"metadata.creationTimestamp" TEXT, "metadata.name" TEXT, "metadata.namespace" TEXT, "something" INT`)).Return(nil, nil)
		// create field table indexes - columns are now sorted alphabetically
		txClient.EXPECT().Exec(fmt.Sprintf(createFieldsIndexFmt, id, "metadata.creationTimestamp", id, "metadata.creationTimestamp")).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createFieldsIndexFmt, id, "metadata.name", id, "metadata.name")).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createFieldsIndexFmt, id, "metadata.namespace", id, "metadata.namespace")).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createFieldsIndexFmt, id, "something", id, "something")).Return(nil, nil)
		// create labels table
		txClient.EXPECT().Exec(fmt.Sprintf(dropLabelsStmtFmt, id)).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createLabelsTableFmt, id, id)).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createLabelsTableIndexFmt, id, id)).Return(nil, nil)
		store.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txClient)
				if err != nil {
					t.Fail()
				}
			})

		opts := ListOptionIndexerOptions{
			Fields:       fields,
			IsNamespaced: true,
		}
		loi, err := NewListOptionIndexer(context.Background(), store, opts)
		assert.Nil(t, err)
		assert.NotNil(t, loi)
	}})
	tests = append(tests, testCase{description: "NewListOptionIndexer() with error returned from NewIndexer(), should return an error", test: func(t *testing.T) {
		txClient := NewMockTxClient(gomock.NewController(t))
		store := NewMockStore(gomock.NewController(t))
		field := &JSONPathField{Path: []string{"something"}}
		fields := map[string]IndexedField{field.ColumnName(): field}
		id := "somename"
		// logic for NewIndexer(), only interested in if this results in error or not
		store.EXPECT().GetName().Return(id).AnyTimes()
		txClient.EXPECT().Exec(gomock.Any()).Return(nil, nil)
		txClient.EXPECT().Exec(gomock.Any()).Return(nil, nil)
		txClient.EXPECT().Exec(gomock.Any()).Return(nil, nil)
		store.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(fmt.Errorf("error")).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txClient)
				if err != nil {
					t.Fail()
				}
			})

		opts := ListOptionIndexerOptions{
			Fields: fields,
		}
		_, err := NewListOptionIndexer(context.Background(), store, opts)
		assert.NotNil(t, err)
	}})
	tests = append(tests, testCase{description: "NewListOptionIndexer() with error returned from Begin(), should return an error", test: func(t *testing.T) {
		ctrl := gomock.NewController(t)
		txClient := NewMockTxClient(ctrl)
		store := NewMockStore(ctrl)
		stmt := NewMockStmt(ctrl)
		field := &JSONPathField{Path: []string{"something"}}
		fields := map[string]IndexedField{field.ColumnName(): field}
		id := "somename"
		// logic for NewIndexer(), only interested in if this results in error or not
		store.EXPECT().GetName().Return(id).AnyTimes()
		txClient.EXPECT().Exec(gomock.Any()).Return(nil, nil)
		txClient.EXPECT().Exec(gomock.Any()).Return(nil, nil)
		txClient.EXPECT().Exec(gomock.Any()).Return(nil, nil)
		store.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txClient)
				if err != nil {
					t.Fail()
				}
			})
		store.EXPECT().RegisterAfterAdd(gomock.Any())
		store.EXPECT().RegisterAfterUpdate(gomock.Any())
		store.EXPECT().Prepare(gomock.Any()).Return(stmt, nil).AnyTimes()
		// end NewIndexer() logic

		store.EXPECT().RegisterAfterAdd(gomock.Any()).Times(3)
		store.EXPECT().RegisterAfterUpdate(gomock.Any()).Times(3)
		store.EXPECT().RegisterAfterDelete(gomock.Any()).Times(1)
		store.EXPECT().RegisterAfterDeleteAll(gomock.Any()).Times(2)
		store.EXPECT().RegisterBeforeDropAll(gomock.Any()).AnyTimes()

		store.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(fmt.Errorf("error"))

		opts := ListOptionIndexerOptions{
			Fields: fields,
		}
		_, err := NewListOptionIndexer(context.Background(), store, opts)
		assert.NotNil(t, err)
	}})
	tests = append(tests, testCase{description: "NewListOptionIndexer() with error from Exec() when creating fields table, should return an error", test: func(t *testing.T) {
		ctrl := gomock.NewController(t)
		txClient := NewMockTxClient(ctrl)
		store := NewMockStore(ctrl)
		stmt := NewMockStmt(ctrl)
		field := &JSONPathField{Path: []string{"something"}}
		fields := map[string]IndexedField{field.ColumnName(): field}
		id := "somename"
		// logic for NewIndexer(), only interested in if this results in error or not
		store.EXPECT().GetName().Return(id).AnyTimes()
		txClient.EXPECT().Exec(gomock.Any()).Return(nil, nil)
		txClient.EXPECT().Exec(gomock.Any()).Return(nil, nil)
		txClient.EXPECT().Exec(gomock.Any()).Return(nil, nil)
		store.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txClient)
				if err != nil {
					t.Fail()
				}
			})
		store.EXPECT().RegisterAfterAdd(gomock.Any())
		store.EXPECT().RegisterAfterUpdate(gomock.Any())
		store.EXPECT().Prepare(gomock.Any()).Return(stmt, nil).AnyTimes()
		// end NewIndexer() logic

		store.EXPECT().RegisterAfterAdd(gomock.Any()).Times(3)
		store.EXPECT().RegisterAfterUpdate(gomock.Any()).Times(3)
		store.EXPECT().RegisterAfterDelete(gomock.Any()).Times(1)
		store.EXPECT().RegisterAfterDeleteAll(gomock.Any()).Times(2)
		store.EXPECT().RegisterBeforeDropAll(gomock.Any()).AnyTimes()

		txClient.EXPECT().Exec(fmt.Sprintf(dropFieldsFmt, id)).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createFieldsTableFmt, id, id, `"metadata.creationTimestamp" TEXT, "metadata.name" TEXT, "metadata.namespace" TEXT, "something" TEXT`)).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createFieldsIndexFmt, id, "metadata.creationTimestamp", id, "metadata.creationTimestamp")).Return(nil, fmt.Errorf("error"))
		store.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(fmt.Errorf("error")).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txClient)
				if err == nil {
					t.Fail()
				}
			})

		opts := ListOptionIndexerOptions{
			Fields:       fields,
			IsNamespaced: true,
		}
		_, err := NewListOptionIndexer(context.Background(), store, opts)
		assert.NotNil(t, err)
	}})
	tests = append(tests, testCase{description: "NewListOptionIndexer() with error from create-labels, should return an error", test: func(t *testing.T) {
		ctrl := gomock.NewController(t)
		txClient := NewMockTxClient(ctrl)
		store := NewMockStore(ctrl)
		stmt := NewMockStmt(ctrl)
		field := &JSONPathField{Path: []string{"something"}}
		fields := map[string]IndexedField{field.ColumnName(): field}
		id := "somename"
		// logic for NewIndexer(), only interested in if this results in error or not
		store.EXPECT().GetName().Return(id).AnyTimes()
		txClient.EXPECT().Exec(gomock.Any()).Return(nil, nil)
		txClient.EXPECT().Exec(gomock.Any()).Return(nil, nil)
		txClient.EXPECT().Exec(gomock.Any()).Return(nil, nil)
		store.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txClient)
				if err != nil {
					t.Fail()
				}
			})
		store.EXPECT().RegisterAfterAdd(gomock.Any())
		store.EXPECT().RegisterAfterUpdate(gomock.Any())
		store.EXPECT().Prepare(gomock.Any()).Return(stmt, nil).AnyTimes()
		// end NewIndexer() logic

		store.EXPECT().RegisterAfterAdd(gomock.Any()).Times(3)
		store.EXPECT().RegisterAfterUpdate(gomock.Any()).Times(3)
		store.EXPECT().RegisterAfterDelete(gomock.Any()).Times(1)
		store.EXPECT().RegisterAfterDeleteAll(gomock.Any()).Times(2)
		store.EXPECT().RegisterBeforeDropAll(gomock.Any()).AnyTimes()

		txClient.EXPECT().Exec(fmt.Sprintf(dropFieldsFmt, id)).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createFieldsTableFmt, id, id, `"metadata.creationTimestamp" TEXT, "metadata.name" TEXT, "metadata.namespace" TEXT, "something" TEXT`)).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createFieldsIndexFmt, id, "metadata.creationTimestamp", id, "metadata.creationTimestamp")).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createFieldsIndexFmt, id, "metadata.name", id, "metadata.name")).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createFieldsIndexFmt, id, "metadata.namespace", id, "metadata.namespace")).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createFieldsIndexFmt, id, "something", id, "something")).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(dropLabelsStmtFmt, id)).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createLabelsTableFmt, id, id)).Return(nil, fmt.Errorf("error"))
		store.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(fmt.Errorf("error")).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txClient)
				if err == nil {
					t.Fail()
				}
			})

		opts := ListOptionIndexerOptions{
			Fields:       fields,
			IsNamespaced: true,
		}
		_, err := NewListOptionIndexer(context.Background(), store, opts)
		assert.NotNil(t, err)
	}})
	tests = append(tests, testCase{description: "NewListOptionIndexer() with error from Commit(), should return an error", test: func(t *testing.T) {
		ctrl := gomock.NewController(t)
		txClient := NewMockTxClient(ctrl)
		store := NewMockStore(ctrl)
		stmt := NewMockStmt(ctrl)
		field := &JSONPathField{Path: []string{"something"}}
		fields := map[string]IndexedField{field.ColumnName(): field}
		id := "somename"
		// logic for NewIndexer(), only interested in if this results in error or not
		store.EXPECT().GetName().Return(id).AnyTimes()
		txClient.EXPECT().Exec(gomock.Any()).Return(nil, nil)
		txClient.EXPECT().Exec(gomock.Any()).Return(nil, nil)
		txClient.EXPECT().Exec(gomock.Any()).Return(nil, nil)
		store.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txClient)
				if err != nil {
					t.Fail()
				}
			})
		store.EXPECT().RegisterAfterAdd(gomock.Any())
		store.EXPECT().RegisterAfterUpdate(gomock.Any())
		store.EXPECT().Prepare(gomock.Any()).Return(stmt, nil).AnyTimes()
		// end NewIndexer() logic

		store.EXPECT().RegisterAfterAdd(gomock.Any()).Times(3)
		store.EXPECT().RegisterAfterUpdate(gomock.Any()).Times(3)
		store.EXPECT().RegisterAfterDelete(gomock.Any()).Times(1)
		store.EXPECT().RegisterAfterDeleteAll(gomock.Any()).Times(2)
		store.EXPECT().RegisterBeforeDropAll(gomock.Any()).AnyTimes()

		txClient.EXPECT().Exec(fmt.Sprintf(dropFieldsFmt, id)).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createFieldsTableFmt, id, id, `"metadata.creationTimestamp" TEXT, "metadata.name" TEXT, "metadata.namespace" TEXT, "something" TEXT`)).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createFieldsIndexFmt, id, "metadata.creationTimestamp", id, "metadata.creationTimestamp")).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createFieldsIndexFmt, id, "metadata.name", id, "metadata.name")).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createFieldsIndexFmt, id, "metadata.namespace", id, "metadata.namespace")).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createFieldsIndexFmt, id, "something", id, "something")).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(dropLabelsStmtFmt, id)).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createLabelsTableFmt, id, id)).Return(nil, nil)
		txClient.EXPECT().Exec(fmt.Sprintf(createLabelsTableIndexFmt, id, id)).Return(nil, nil)
		store.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(fmt.Errorf("error")).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txClient)
				if err != nil {
					t.Fail()
				}
			})

		opts := ListOptionIndexerOptions{
			Fields:       fields,
			IsNamespaced: true,
		}
		_, err := NewListOptionIndexer(context.Background(), store, opts)
		assert.NotNil(t, err)
	}})

	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) { test.test(t) })
	}
}

func TestMakeAugmentedDBQuery(t *testing.T) {
	type testCase struct {
		description    string
		podSelectors   []string
		expectedQuery  string
		expectedParams []any
		expectedErr    error
	}

	var tests []testCase
	tests = append(tests, testCase{description: "TestMakeAugmentedDBQuery: no selectors",
		podSelectors: nil,
		expectedErr:  fmt.Errorf("nothing to select"),
	})
	tests = append(tests, testCase{description: "TestMakeAugmentedDBQuery: one namespace",
		podSelectors: []string{"ns1"},
		expectedQuery: `SELECT f1."metadata.namespace" as NS,  f1."metadata.name" as POD, f1."metadata.state.name" AS STATENAME, f1."metadata.state.error" AS ERROR, f1."metadata.state.message" AS SMESSAGE, f1."metadata.state.transitioning" AS TRANSITIONING, lt1.label as LAB, lt1.value as VAL
    FROM "_v1_Pod_fields" f1
    JOIN "_v1_Pod_labels" lt1 ON f1.key = lt1.key
    WHERE f1."metadata.namespace" IN (?)`,
		expectedParams: []any{"ns1"},
	})
	tests = append(tests, testCase{description: "TestMakeAugmentedDBQuery: 3 namespaces",
		podSelectors: []string{"ns2", "ns4", "ns3"},
		expectedQuery: `SELECT f1."metadata.namespace" as NS,  f1."metadata.name" as POD, f1."metadata.state.name" AS STATENAME, f1."metadata.state.error" AS ERROR, f1."metadata.state.message" AS SMESSAGE, f1."metadata.state.transitioning" AS TRANSITIONING, lt1.label as LAB, lt1.value as VAL
    FROM "_v1_Pod_fields" f1
    JOIN "_v1_Pod_labels" lt1 ON f1.key = lt1.key
    WHERE f1."metadata.namespace" IN (?, ?, ?)`,
		expectedParams: []any{"ns2", "ns3", "ns4"},
	})

	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) {
			query, params, err := makeAugmentedDBQuery(test.podSelectors, "_v1_Pod")
			if test.expectedErr != nil {
				assert.Error(t, err)
				return
			}
			require.Nil(t, err)
			assert.Equal(t, test.expectedQuery, query)
			expectedParamsAsString := make([]string, len(test.expectedParams), len(test.expectedParams))
			for i, s := range test.expectedParams {
				expectedParamsAsString[i] = s.(string)
			}
			actualParamsAsString := make([]string, len(params), len(params))
			for i, s := range params {
				actualParamsAsString[i] = s.(string)
			}
			cmpFunc := func(a, b any) int { return strings.Compare(a.(string), b.(string)) }
			sortedExpectedParams := slices.SortedStableFunc(slices.Values(test.expectedParams), cmpFunc)
			sortedParams := slices.SortedStableFunc(slices.Values(params), cmpFunc)
			assert.Equal(t, sortedExpectedParams, sortedParams)
		})
	}
}

func TestDropAll(t *testing.T) {
	ctx := t.Context()

	gvk := corev1.SchemeGroupVersion.WithKind("ConfigMap")
	opts := ListOptionIndexerOptions{
		IsNamespaced: true,
	}
	loi, dbPath, err := makeListOptionIndexer(ctx, gvk, opts, false, nil)
	defer cleanTempFiles(dbPath)
	assert.NoError(t, err)

	obj1 := &unstructured.Unstructured{
		Object: map[string]any{
			"metadata": map[string]any{
				"name": "obj1",
			},
		},
	}
	obj1.SetGroupVersionKind(gvk)
	err = loi.Add(obj1)
	assert.NoError(t, err)

	_, _, _, _, err = loi.ListByOptions(ctx, &sqltypes.ListOptions{}, []partition.Partition{{All: true}}, "")
	assert.NoError(t, err)

	loi.DropAll(ctx)

	_, _, _, _, err = loi.ListByOptions(ctx, &sqltypes.ListOptions{}, []partition.Partition{{All: true}}, "")
	assert.Error(t, err)
}

func TestWatchEncryption(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	gvk := corev1.SchemeGroupVersion.WithKind("Pod")

	field1 := &JSONPathField{Path: []string{"metadata", "somefield"}}
	field2 := &JSONPathField{Path: []string{"spec", "replicas"}}
	field3 := &JSONPathField{Path: []string{"spec", "minReplicas"}}
	opts := ListOptionIndexerOptions{
		Fields: map[string]IndexedField{
			field1.ColumnName(): field1,
			field2.ColumnName(): field2,
			field3.ColumnName(): field3,
		},
		IsNamespaced: true,
	}
	// shouldEncrypt = true to ensure we can write + read from encrypted events
	loi, dbPath, err := makeListOptionIndexer(ctx, gvk, opts, true, emptyNamespaceList)
	defer cleanTempFiles(dbPath)
	assert.NoError(t, err)

	foo := &unstructured.Unstructured{
		Object: map[string]any{
			"metadata": map[string]any{
				"name": "foo",
			},
			"spec": map[string]any{
				"replicas": int64(1),
			},
		},
	}
	foo.SetGroupVersionKind(gvk)
	foo.SetResourceVersion("100")
	foo2 := foo.DeepCopy()
	foo2.SetResourceVersion("120")

	startWatcher := func(ctx context.Context) (chan watch.Event, chan error) {
		errCh := make(chan error, 1)
		eventsCh := make(chan watch.Event, 100)
		go func() {
			watchErr := loi.Watch(ctx, WatchOptions{
				// Make a watch request to this specific resource version to be sure we go get from SQL database
				ResourceVersion: "100",
			}, eventsCh)
			errCh <- watchErr
		}()
		time.Sleep(100 * time.Millisecond)
		return eventsCh, errCh
	}

	waitStopWatcher := func(errCh chan error) error {
		select {
		case <-time.After(time.Second * 5):
			return fmt.Errorf("not finished in time")
		case err := <-errCh:
			return err
		}
	}

	receiveEvents := func(eventsCh chan watch.Event) []watch.Event {
		timer := time.NewTimer(time.Millisecond * 50)
		var events []watch.Event
		for {
			select {
			case <-timer.C:
				return events
			case ev := <-eventsCh:
				events = append(events, ev)
			}
		}
	}

	err = loi.Add(foo)
	assert.NoError(t, err)
	err = loi.Update(foo2)
	assert.NoError(t, err)

	watcher1, errCh1 := startWatcher(ctx)
	events := receiveEvents(watcher1)
	assert.Len(t, events, 1)
	assert.Equal(t, []watch.Event{
		{
			Type:   watch.Modified,
			Object: foo2,
		},
	}, events)

	cancel()

	err = waitStopWatcher(errCh1)
	assert.NoError(t, err)
}

func TestWatchMany(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	gvk := corev1.SchemeGroupVersion.WithKind("Pod")

	field1 := &JSONPathField{Path: []string{"metadata", "somefield"}}
	field2 := &JSONPathField{Path: []string{"spec", "replicas"}}
	field3 := &JSONPathField{Path: []string{"spec", "minReplicas"}}
	opts := ListOptionIndexerOptions{
		Fields: map[string]IndexedField{
			field1.ColumnName(): field1,
			field2.ColumnName(): field2,
			field3.ColumnName(): field3,
		},
		IsNamespaced: true,
	}
	loi, dbPath, err := makeListOptionIndexer(ctx, gvk, opts, false, emptyNamespaceList)
	defer cleanTempFiles(dbPath)
	assert.NoError(t, err)

	startWatcher := func(ctx context.Context) (chan watch.Event, chan error) {
		errCh := make(chan error, 1)
		eventsCh := make(chan watch.Event, 100)
		go func() {
			watchErr := loi.Watch(ctx, WatchOptions{}, eventsCh)
			errCh <- watchErr
		}()
		time.Sleep(100 * time.Millisecond)
		return eventsCh, errCh
	}

	waitStopWatcher := func(errCh chan error) error {
		select {
		case <-time.After(time.Second * 5):
			return fmt.Errorf("not finished in time")
		case err := <-errCh:
			return err
		}
	}

	receiveEvents := func(eventsCh chan watch.Event) []watch.Event {
		timer := time.NewTimer(time.Millisecond * 50)
		var events []watch.Event
		for {
			select {
			case <-timer.C:
				return events
			case ev := <-eventsCh:
				events = append(events, ev)
			}
		}
	}
	watcher1, errCh1 := startWatcher(ctx)
	events := receiveEvents(watcher1)
	assert.Len(t, events, 0)

	foo := &unstructured.Unstructured{
		Object: map[string]any{
			"metadata": map[string]any{
				"name": "foo",
			},
			"spec": map[string]any{
				"replicas":    int64(1),
				"minReplicas": float64(1.0),
			},
		},
	}
	foo.SetGroupVersionKind(gvk)
	foo.SetResourceVersion("100")
	foo2 := foo.DeepCopy()
	foo2.SetResourceVersion("120")
	foo2.SetLabels(map[string]string{
		"hello": "world",
	})
	foo3 := foo.DeepCopy()
	foo3.SetResourceVersion("140")
	foo4 := foo2.DeepCopy()
	foo4.SetResourceVersion("160")

	err = loi.Add(foo)
	assert.NoError(t, err)

	events = receiveEvents(watcher1)
	assert.Equal(t, []watch.Event{{Type: watch.Added, Object: foo}}, events)

	ctx2, cancel2 := context.WithCancel(context.Background())
	watcher2, errCh2 := startWatcher(ctx2)

	err = loi.Update(foo2)
	assert.NoError(t, err)

	events = receiveEvents(watcher1)
	assert.Equal(t, []watch.Event{{Type: watch.Modified, Object: foo2}}, events)

	events = receiveEvents(watcher2)
	assert.Equal(t, []watch.Event{{Type: watch.Modified, Object: foo2}}, events)

	watcher3, errCh3 := startWatcher(ctx)

	cancel2()
	err = waitStopWatcher(errCh2)
	assert.NoError(t, err)

	err = loi.Delete(foo2)
	assert.NoError(t, err)
	err = loi.Add(foo3)
	assert.NoError(t, err)
	err = loi.Update(foo4)
	assert.NoError(t, err)

	events = receiveEvents(watcher3)
	assert.Equal(t, []watch.Event{
		{Type: watch.Deleted, Object: foo2},
		{Type: watch.Added, Object: foo3},
		{Type: watch.Modified, Object: foo4},
	}, events)

	// Verify cancelled watcher don't receive anything anymore
	events = receiveEvents(watcher2)
	assert.Len(t, events, 0)

	events = receiveEvents(watcher1)
	assert.Equal(t, []watch.Event{
		{Type: watch.Deleted, Object: foo2},
		{Type: watch.Added, Object: foo3},
		{Type: watch.Modified, Object: foo4},
	}, events)

	cancel()
	err = waitStopWatcher(errCh1)
	assert.NoError(t, err)

	err = waitStopWatcher(errCh3)
	assert.NoError(t, err)
}

func TestWatchFilter(t *testing.T) {
	gvk := corev1.SchemeGroupVersion.WithKind("TestKind")
	startWatcher := func(ctx context.Context, loi *ListOptionIndexer, filter WatchFilter) (chan watch.Event, chan error) {
		errCh := make(chan error, 1)
		eventsCh := make(chan watch.Event, 100)
		go func() {
			watchErr := loi.Watch(ctx, WatchOptions{Filter: filter}, eventsCh)
			errCh <- watchErr
		}()
		time.Sleep(100 * time.Millisecond)
		return eventsCh, errCh
	}

	waitStopWatcher := func(errCh chan error) error {
		select {
		case <-time.After(time.Second * 5):
			return fmt.Errorf("not finished in time")
		case err := <-errCh:
			return err
		}
	}

	receiveEvents := func(eventsCh chan watch.Event) []watch.Event {
		timer := time.NewTimer(time.Millisecond * 50)
		var events []watch.Event
		for {
			select {
			case <-timer.C:
				return events
			case ev := <-eventsCh:
				events = append(events, ev)
			}
		}
	}

	foo := &unstructured.Unstructured{}
	foo.SetGroupVersionKind(gvk)
	foo.SetName("foo")
	foo.SetNamespace("foo")
	foo.SetLabels(map[string]string{
		"app": "foo",
	})

	fooUpdated := foo.DeepCopy()
	fooUpdated.SetLabels(map[string]string{
		"app": "changed",
	})

	bar := &unstructured.Unstructured{}
	bar.SetGroupVersionKind(gvk)
	bar.SetName("bar")
	bar.SetNamespace("bar")
	bar.SetLabels(map[string]string{
		"app": "bar",
	})

	appSelector, err := labels.Parse("app=foo")
	assert.NoError(t, err)

	tests := []struct {
		name           string
		filter         WatchFilter
		setupStore     func(store cache.Store) error
		expectedEvents []watch.Event
	}{
		{
			name:   "namespace filter",
			filter: WatchFilter{Namespace: "foo"},
			setupStore: func(store cache.Store) error {
				err := store.Add(foo)
				if err != nil {
					return err
				}
				err = store.Add(bar)
				if err != nil {
					return err
				}
				return nil
			},
			expectedEvents: []watch.Event{{Type: watch.Added, Object: foo}},
		},
		{
			name:   "selector filter",
			filter: WatchFilter{Selector: appSelector},
			setupStore: func(store cache.Store) error {
				err := store.Add(foo)
				if err != nil {
					return err
				}
				err = store.Add(bar)
				if err != nil {
					return err
				}
				err = store.Update(fooUpdated)
				if err != nil {
					return err
				}
				return nil
			},
			expectedEvents: []watch.Event{
				{Type: watch.Added, Object: foo},
				{Type: watch.Modified, Object: fooUpdated},
			},
		},
		{
			name:   "id filter",
			filter: WatchFilter{ID: "foo"},
			setupStore: func(store cache.Store) error {
				err := store.Add(foo)
				if err != nil {
					return err
				}
				err = store.Add(bar)
				if err != nil {
					return err
				}
				err = store.Update(fooUpdated)
				if err != nil {
					return err
				}
				err = store.Update(foo)
				if err != nil {
					return err
				}
				return nil
			},
			expectedEvents: []watch.Event{
				{Type: watch.Added, Object: foo},
				{Type: watch.Modified, Object: fooUpdated},
				{Type: watch.Modified, Object: foo},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())

			field := &JSONPathField{Path: []string{"metadata", "somefield"}}
			opts := ListOptionIndexerOptions{
				Fields:       map[string]IndexedField{field.ColumnName(): field},
				IsNamespaced: true,
			}
			loi, dbPath, err := makeListOptionIndexer(ctx, gvk, opts, false, emptyNamespaceList)
			defer cleanTempFiles(dbPath)
			assert.NoError(t, err)

			wCh, errCh := startWatcher(ctx, loi, WatchFilter{
				Namespace: "foo",
			})

			if test.setupStore != nil {
				err = test.setupStore(loi)
				assert.NoError(t, err)
			}

			events := receiveEvents(wCh)
			assert.Equal(t, test.expectedEvents, events)

			cancel()
			err = waitStopWatcher(errCh)
			assert.NoError(t, err)

		})
	}

}

func TestWatchResourceVersion(t *testing.T) {
	gvk := corev1.SchemeGroupVersion.WithKind("ConfigMap")
	startWatcher := func(ctx context.Context, loi *ListOptionIndexer, rv string) (chan watch.Event, chan error) {
		errCh := make(chan error, 1)
		eventsCh := make(chan watch.Event, 100)
		go func() {
			watchErr := loi.Watch(ctx, WatchOptions{ResourceVersion: rv}, eventsCh)
			errCh <- watchErr
		}()
		time.Sleep(100 * time.Millisecond)
		return eventsCh, errCh
	}

	waitStopWatcher := func(errCh chan error) error {
		select {
		case <-time.After(time.Second * 5):
			return fmt.Errorf("not finished in time")
		case err := <-errCh:
			return err
		}
	}

	receiveEvents := func(eventsCh chan watch.Event) []watch.Event {
		timer := time.NewTimer(time.Millisecond * 50)
		var events []watch.Event
		for {
			select {
			case <-timer.C:
				return events
			case ev := <-eventsCh:
				events = append(events, ev)
			}
		}
	}

	foo := &unstructured.Unstructured{}
	foo.SetGroupVersionKind(gvk)
	foo.SetResourceVersion("100")
	foo.SetName("foo")
	foo.SetNamespace("foo")
	foo.Object["id"] = "foo/foo"
	foo.SetLabels(map[string]string{
		"app": "foo",
	})

	fooUpdated := foo.DeepCopy()
	fooUpdated.SetResourceVersion("120")
	fooUpdated.SetLabels(map[string]string{
		"app": "changed",
	})

	bar := &unstructured.Unstructured{}
	bar.SetGroupVersionKind(gvk)
	bar.SetResourceVersion("150")
	bar.SetName("bar")
	bar.SetNamespace("bar")
	bar.Object["id"] = "bar/bar"
	bar.SetLabels(map[string]string{
		"app": "bar",
	})

	barDeleted := bar.DeepCopy()
	barDeleted.SetResourceVersion("160")

	barNew := bar.DeepCopy()
	barNew.SetResourceVersion("170")

	parentCtx := context.Background()

	opts := ListOptionIndexerOptions{
		IsNamespaced: true,
	}
	loi, dbPath, err := makeListOptionIndexer(parentCtx, gvk, opts, false, emptyNamespaceList)
	defer cleanTempFiles(dbPath)
	assert.NoError(t, err)

	getRV := func(t *testing.T) string {
		t.Helper()
		list, _, _, _, err := loi.ListByOptions(parentCtx, &sqltypes.ListOptions{}, []partition.Partition{{All: true}}, "")
		assert.NoError(t, err)
		return list.GetResourceVersion()
	}

	err = loi.Add(foo)
	assert.NoError(t, err)
	rv1 := getRV(t)

	err = loi.Update(fooUpdated)
	assert.NoError(t, err)
	rv2 := getRV(t)

	err = loi.Add(bar)
	assert.NoError(t, err)
	rv3 := getRV(t)

	err = loi.Delete(barDeleted)
	assert.NoError(t, err)
	rv4 := getRV(t)

	err = loi.Add(barNew)
	assert.NoError(t, err)
	rv5 := getRV(t)

	tests := []struct {
		rv             string
		expectedEvents []watch.Event
		expectedErr    error
	}{
		{
			rv: "",
		},
		{
			rv: rv1,
			expectedEvents: []watch.Event{
				{Type: watch.Modified, Object: fooUpdated},
				{Type: watch.Added, Object: bar},
				{Type: watch.Deleted, Object: barDeleted},
				{Type: watch.Added, Object: barNew},
			},
		},
		{
			rv: rv2,
			expectedEvents: []watch.Event{
				{Type: watch.Added, Object: bar},
				{Type: watch.Deleted, Object: barDeleted},
				{Type: watch.Added, Object: barNew},
			},
		},
		{
			rv: rv3,
			expectedEvents: []watch.Event{
				{Type: watch.Deleted, Object: barDeleted},
				{Type: watch.Added, Object: barNew},
			},
		},
		{
			rv: rv4,
			expectedEvents: []watch.Event{
				{Type: watch.Added, Object: barNew},
			},
		},
		{
			rv:             rv5,
			expectedEvents: nil,
		},
		{
			rv:          "unknown",
			expectedErr: ErrTooOld,
		},
	}

	for _, test := range tests {
		t.Run(test.rv, func(t *testing.T) {
			ctx, cancel := context.WithCancel(parentCtx)
			watcherCh, errCh := startWatcher(ctx, loi, test.rv)
			gotEvents := receiveEvents(watcherCh)

			cancel()
			err := waitStopWatcher(errCh)
			if test.expectedErr != nil {
				assert.ErrorIs(t, err, ErrTooOld)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, test.expectedEvents, gotEvents)
			}
		})
	}
}

func TestReplaceRevisionConsistency(t *testing.T) {
	gvk := corev1.SchemeGroupVersion.WithKind("ConfigMap")
	parentCtx := context.Background()

	opts := ListOptionIndexerOptions{
		IsNamespaced: true,
	}
	loi, dbPath, err := makeListOptionIndexer(parentCtx, gvk, opts, false, emptyNamespaceList)
	defer cleanTempFiles(dbPath)
	assert.NoError(t, err)

	// Objects as delivered by the informer's ListWatch: sorted by ascending
	// resourceVersion. Every object's revision is below the collection revision.
	const collectionRV = "500"
	objectRVs := []string{"110", "125", "140", "155", "170", "185", "200"}
	objects := make([]any, 0, len(objectRVs))
	for i, rv := range objectRVs {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(gvk)
		name := fmt.Sprintf("obj-%d", i)
		obj.SetName(name)
		obj.SetNamespace("default")
		obj.SetResourceVersion(rv)
		obj.Object["id"] = "default/" + name
		objects = append(objects, obj)
	}

	err = loi.Replace(objects, collectionRV)
	assert.NoError(t, err)

	// The cache must advertise the collection revision from the relist, not an
	// arbitrary per-object revision.
	assert.Equal(t, []string{collectionRV}, loi.GetLatestResourceVersion())

	// A list that supplies any revision up to the collection revision must
	// succeed rather than fail with ErrUnknownRevision.
	for _, rv := range []string{objectRVs[0], objectRVs[len(objectRVs)-1], collectionRV} {
		list, _, _, _, listErr := loi.ListByOptions(parentCtx, &sqltypes.ListOptions{Revision: rv}, []partition.Partition{{All: true}}, "")
		if assert.NoError(t, listErr, "list at revision %s should not error", rv) {
			assert.Equal(t, collectionRV, list.GetResourceVersion())
		}
	}

	// A watcher rewound to the first replaced object's revision must observe the
	// remaining objects in ascending revision order (never a higher revision
	// followed by a lower one).
	ctx, cancel := context.WithCancel(parentCtx)
	defer cancel()
	eventsCh := make(chan watch.Event, 100)
	errCh := make(chan error, 1)
	go func() {
		errCh <- loi.Watch(ctx, WatchOptions{ResourceVersion: objectRVs[0]}, eventsCh)
	}()

	var gotRVs []string
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
loop:
	for range objectRVs[1:] {
		select {
		case ev := <-eventsCh:
			gotRVs = append(gotRVs, ev.Object.(*unstructured.Unstructured).GetResourceVersion())
		case <-timer.C:
			break loop
		}
	}
	cancel()
	<-errCh

	assert.Equal(t, objectRVs[1:], gotRVs)
	assert.IsIncreasing(t, gotRVs)
}

func TestWatchAtCollectionRevision(t *testing.T) {
	gvk := corev1.SchemeGroupVersion.WithKind("ConfigMap")
	parentCtx := context.Background()

	opts := ListOptionIndexerOptions{
		IsNamespaced: true,
	}
	loi, dbPath, err := makeListOptionIndexer(parentCtx, gvk, opts, false, emptyNamespaceList)
	defer cleanTempFiles(dbPath)
	assert.NoError(t, err)

	// Relist: every object's revision is strictly below the collection revision,
	// which is what list results advertise.
	const collectionRV = "500"
	objectRVs := []string{"110", "125", "140"}
	objects := make([]any, 0, len(objectRVs))
	for i, rv := range objectRVs {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(gvk)
		name := fmt.Sprintf("obj-%d", i)
		obj.SetName(name)
		obj.SetNamespace("default")
		obj.SetResourceVersion(rv)
		obj.Object["id"] = "default/" + name
		objects = append(objects, obj)
	}
	err = loi.Replace(objects, collectionRV)
	assert.NoError(t, err)
	assert.Equal(t, []string{collectionRV}, loi.GetLatestResourceVersion())

	// Regression for the revision advertised by a relist being unusable for a
	// follow-up watch: a client that lists (getting collectionRV) and then
	// watches at that revision must not get ErrTooOld. The collection revision
	// is not itself an event in the log, so the old exact-match rewind failed.
	ctx, cancel := context.WithCancel(parentCtx)
	defer cancel()
	eventsCh := make(chan watch.Event, 10)
	errCh := make(chan error, 1)
	go func() {
		errCh <- loi.Watch(ctx, WatchOptions{ResourceVersion: collectionRV}, eventsCh)
	}()

	// Give the watcher a moment to establish, then make a real change at a
	// revision above the collection revision. The caught-up watcher must
	// receive it rather than erroring or silently dropping it.
	time.Sleep(100 * time.Millisecond)
	newObj := &unstructured.Unstructured{}
	newObj.SetGroupVersionKind(gvk)
	newObj.SetName("obj-new")
	newObj.SetNamespace("default")
	newObj.SetResourceVersion("510")
	newObj.Object["id"] = "default/obj-new"
	assert.NoError(t, loi.Add(newObj))

	select {
	case ev := <-eventsCh:
		assert.Equal(t, watch.Added, ev.Type)
		assert.Equal(t, "510", ev.Object.(*unstructured.Unstructured).GetResourceVersion())
	case err := <-errCh:
		t.Fatalf("watch at the advertised collection revision must not error, got: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the post-relist change event")
	}
	cancel()
	<-errCh

	// A revision below everything the cache holds (older than the oldest event
	// and below the collection revision) is still genuinely too old.
	tooOldCtx, tooOldCancel := context.WithCancel(parentCtx)
	defer tooOldCancel()
	err = loi.Watch(tooOldCtx, WatchOptions{ResourceVersion: "50"}, make(chan watch.Event, 1))
	assert.ErrorIs(t, err, ErrTooOld)
}

func TestNonNumberResourceVersion(t *testing.T) {
	ctx := context.Background()
	gvk := corev1.SchemeGroupVersion.WithKind("TestKind")

	field := &JSONPathField{Path: []string{"metadata", "somefield"}}
	opts := ListOptionIndexerOptions{
		Fields:       map[string]IndexedField{field.ColumnName(): field},
		IsNamespaced: true,
	}
	loi, dbPath, err := makeListOptionIndexer(ctx, gvk, opts, false, emptyNamespaceList)
	defer cleanTempFiles(dbPath)
	assert.NoError(t, err)

	foo := &unstructured.Unstructured{
		Object: map[string]any{
			"metadata": map[string]any{
				"name": "foo",
			},
			"id": "/foo",
		},
	}
	foo.SetGroupVersionKind(gvk)
	foo.SetResourceVersion("a")
	foo2 := foo.DeepCopy()
	foo2.SetResourceVersion("b")
	foo2.SetLabels(map[string]string{
		"hello": "world",
	})
	bar := &unstructured.Unstructured{
		Object: map[string]any{
			"metadata": map[string]any{
				"name": "bar",
			},
			"id": "/bar",
		},
	}
	bar.SetGroupVersionKind(gvk)
	bar.SetResourceVersion("c")
	err = loi.Add(foo)
	assert.NoError(t, err)
	err = loi.Update(foo2)
	assert.NoError(t, err)
	err = loi.Add(bar)
	assert.NoError(t, err)

	expectedUnstructured := &unstructured.Unstructured{
		Object: map[string]any{
			"items": []any{bar.Object, foo2.Object},
		},
	}
	expectedList, err := expectedUnstructured.ToList()
	require.NoError(t, err)

	list, _, _, _, err := loi.ListByOptions(ctx, &sqltypes.ListOptions{}, []partition.Partition{{All: true}}, "")
	require.NoError(t, err)
	assert.Equal(t, expectedList.Items, list.Items)
}
func TestSummaryOnly(t *testing.T) {
	ctx := context.Background()
	gvk := corev1.SchemeGroupVersion.WithKind("TestKind")

	field := &JSONPathField{Path: []string{"metadata", "somefield"}}
	opts := ListOptionIndexerOptions{
		Fields:       map[string]IndexedField{field.ColumnName(): field},
		IsNamespaced: true,
	}
	loi, dbPath, err := makeListOptionIndexer(ctx, gvk, opts, false, emptyNamespaceList)
	defer cleanTempFiles(dbPath)
	assert.NoError(t, err)

	foo := &unstructured.Unstructured{
		Object: map[string]any{
			"metadata": map[string]any{
				"name": "foo",
			},
			"id": "/foo",
		},
	}
	foo.SetGroupVersionKind(gvk)
	foo.SetResourceVersion("a")
	foo2 := foo.DeepCopy()
	foo2.SetResourceVersion("b")
	foo2.SetLabels(map[string]string{
		"hello": "world",
	})
	bar := &unstructured.Unstructured{
		Object: map[string]any{
			"metadata": map[string]any{
				"name": "bar",
			},
			"id": "/bar",
		},
	}
	bar.SetGroupVersionKind(gvk)
	bar.SetResourceVersion("c")
	err = loi.Add(foo)
	assert.NoError(t, err)
	err = loi.Update(foo2)
	assert.NoError(t, err)
	err = loi.Add(bar)
	require.NoError(t, err)

	listOptions := &sqltypes.ListOptions{
		SummaryFieldList: [][]string{{"metadata", "name"}},
		SummaryOnly:      true,
	}
	list, total, summary, _, err := loi.ListByOptions(ctx, listOptions, []partition.Partition{{All: true}}, "")
	require.NoError(t, err)
	assert.Equal(t, 2, total)
	assert.Len(t, list.Items, 0)
	summaryItems := summary.SummaryItems
	assert.Len(t, summaryItems, 1)
	summaryEntry := summaryItems[0]
	assert.Equal(t, "metadata.name", summaryEntry.Property)
	counts := summaryEntry.Counts
	require.NotNil(t, counts["bar"])
	require.NotNil(t, counts["foo"])
	assert.Equal(t, 1, counts["bar"].Total)
	assert.Equal(t, 1, counts["foo"].Total)
}

// Test that we don't panic in case the transaction fails but stil manages to add a watcher
func TestWatchCancel(t *testing.T) {
	gvk := corev1.SchemeGroupVersion.WithKind("TestKind")
	startWatcher := func(ctx context.Context, loi *ListOptionIndexer, rv string) (chan watch.Event, chan error) {
		eventsCh := make(chan watch.Event, 1)
		errCh := make(chan error, 1)
		go func() {
			watchErr := loi.Watch(ctx, WatchOptions{ResourceVersion: rv}, eventsCh)
			errCh <- watchErr
			close(eventsCh)
		}()
		time.Sleep(100 * time.Millisecond)
		return eventsCh, errCh
	}

	ctx := context.Background()

	field := &JSONPathField{Path: []string{"metadata", "somefield"}}
	opts := ListOptionIndexerOptions{
		Fields:       map[string]IndexedField{field.ColumnName(): field},
		IsNamespaced: true,
	}
	loi, dbPath, err := makeListOptionIndexer(ctx, gvk, opts, false, emptyNamespaceList)
	defer cleanTempFiles(dbPath)
	assert.NoError(t, err)

	foo := &unstructured.Unstructured{
		Object: map[string]any{
			"metadata": map[string]any{
				"name": "foo",
			},
		},
	}
	foo.SetGroupVersionKind(gvk)
	foo.SetResourceVersion("100")

	foo2 := foo.DeepCopy()
	foo2.SetResourceVersion("200")

	foo3 := foo.DeepCopy()
	foo3.SetResourceVersion("300")

	err = loi.Add(foo)
	assert.NoError(t, err)
	loi.Add(foo2)
	assert.NoError(t, err)
	loi.Add(foo3)
	assert.NoError(t, err)

	watchCtx, watchCancel := context.WithCancel(ctx)

	eventsCh, errCh := startWatcher(watchCtx, loi, "100")

	<-eventsCh

	watchCancel()

	<-eventsCh

	go func() {
		foo4 := foo.DeepCopy()
		foo4.SetResourceVersion("400")
		loi.Add(foo4)
	}()
	<-errCh
	time.Sleep(1 * time.Second)
}

func TestListByOptionsNamespaceClassificationFilters(t *testing.T) {
	ctx := context.Background()

	m, err := encryption.NewManager()
	require.NoError(t, err)
	client, dbPath, err := db.NewClient(ctx, nil, m, m, true)
	require.NoError(t, err)
	defer cleanTempFiles(dbPath)

	newLOI := func(gvk schema.GroupVersionKind, opts ListOptionIndexerOptions) *ListOptionIndexer {
		example := &unstructured.Unstructured{}
		example.SetGroupVersionKind(gvk)
		s, err := store.NewStore(ctx, example, cache.DeletionHandlingMetaNamespaceKeyFunc, client, false, gvk, informerNameFromGVK(gvk), nil, nil)
		require.NoError(t, err)
		loi, err := NewListOptionIndexer(ctx, s, opts)
		require.NoError(t, err)
		return loi
	}
	nsGVK := schema.GroupVersionKind{Version: "v1", Kind: "Namespace"}
	cmGVK := schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}
	nodeGVK := schema.GroupVersionKind{Version: "v1", Kind: "Node"}

	nsLOI := newLOI(nsGVK, ListOptionIndexerOptions{Fields: map[string]IndexedField{
		NamespaceIsSystemField:  &ComputedField{Name: NamespaceIsSystemField, Type: "INTEGER", GetValueFunc: ExtractNamespaceIsSystem},
		NamespaceIsObscureField: &ComputedField{Name: NamespaceIsObscureField, Type: "INTEGER", GetValueFunc: ExtractNamespaceIsObscure},
	}})
	cmLOI := newLOI(cmGVK, ListOptionIndexerOptions{
		Fields:       map[string]IndexedField{"id": &JSONPathField{Path: []string{"id"}}},
		IsNamespaced: true,
	})
	nodeLOI := newLOI(nodeGVK, ListOptionIndexerOptions{})

	sysAnnotation := map[string]string{"management.cattle.io/system-namespace": "true"}
	namespaces := []struct {
		name        string
		annotations map[string]string
		labels      map[string]string
	}{
		{name: "user-ns"},
		{name: "kube-system"},
		{name: "cattle-fleet-system"},
		{name: "p-abc", annotations: sysAnnotation},
		{name: "c-xyz", annotations: sysAnnotation},
		{name: "u-plain"},
		{name: "proj-ns", labels: map[string]string{"field.cattle.io/projectId": "p-abc"}},
	}
	for _, ns := range namespaces {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(nsGVK)
		obj.SetName(ns.name)
		obj.SetAnnotations(ns.annotations)
		obj.SetLabels(ns.labels)
		require.NoError(t, nsLOI.Add(obj))

		cm := &unstructured.Unstructured{}
		cm.SetGroupVersionKind(cmGVK)
		cm.SetNamespace(ns.name)
		cm.SetName("cm-" + ns.name)
		require.NoError(t, cmLOI.Add(cm))
	}
	// A configmap whose namespace isn't (yet) in the namespace cache.
	orphan := &unstructured.Unstructured{}
	orphan.SetGroupVersionKind(cmGVK)
	orphan.SetNamespace("missing-ns")
	orphan.SetName("cm-missing-ns")
	require.NoError(t, cmLOI.Add(orphan))

	for _, name := range []string{"node-1", "node-2"} {
		node := &unstructured.Unstructured{}
		node.SetGroupVersionKind(nodeGVK)
		node.SetName(name)
		require.NoError(t, nodeLOI.Add(node))
	}

	projectFilter := func(name string) sqltypes.OrFilter {
		return sqltypes.OrFilter{Filters: []sqltypes.Filter{
			{Field: []string{"metadata", "name"}, Matches: []string{name}, Op: sqltypes.In},
			{Field: []string{"metadata", "labels", "field.cattle.io/projectId"}, Matches: []string{name}, Op: sqltypes.In},
		}}
	}
	only, exclude := sqltypes.NamespaceFilterOnly, sqltypes.NamespaceFilterExclude

	tests := []struct {
		name      string
		loi       *ListOptionIndexer
		lo        sqltypes.ListOptions
		wantNames []string
		wantTotal int // only checked when > 0
	}{
		{
			name: "configmaps: no filters",
			loi:  cmLOI,
			wantNames: []string{"cm-user-ns", "cm-kube-system", "cm-cattle-fleet-system", "cm-p-abc", "cm-c-xyz",
				"cm-u-plain", "cm-proj-ns", "cm-missing-ns"},
		},
		{
			name: "configmaps: obscure exclude",
			loi:  cmLOI,
			lo:   sqltypes.ListOptions{ObscureNamespacesFilter: exclude},
			wantNames: []string{"cm-user-ns", "cm-kube-system", "cm-cattle-fleet-system", "cm-u-plain", "cm-proj-ns",
				"cm-missing-ns"},
		},
		{
			name:      "configmaps: obscure only",
			loi:       cmLOI,
			lo:        sqltypes.ListOptions{ObscureNamespacesFilter: only},
			wantNames: []string{"cm-p-abc", "cm-c-xyz"},
		},
		{
			name:      "configmaps: system exclude",
			loi:       cmLOI,
			lo:        sqltypes.ListOptions{SystemNamespacesFilter: exclude},
			wantNames: []string{"cm-user-ns", "cm-u-plain", "cm-proj-ns", "cm-missing-ns"},
		},
		{
			name:      "configmaps: system only",
			loi:       cmLOI,
			lo:        sqltypes.ListOptions{SystemNamespacesFilter: only},
			wantNames: []string{"cm-kube-system", "cm-cattle-fleet-system", "cm-p-abc", "cm-c-xyz"},
		},
		{
			name:      "configmaps: system only and obscure exclude",
			loi:       cmLOI,
			lo:        sqltypes.ListOptions{SystemNamespacesFilter: only, ObscureNamespacesFilter: exclude},
			wantNames: []string{"cm-kube-system", "cm-cattle-fleet-system"},
		},
		{
			name:      "configmaps: projectsornamespaces",
			loi:       cmLOI,
			lo:        sqltypes.ListOptions{ProjectsOrNamespaces: projectFilter("p-abc")},
			wantNames: []string{"cm-p-abc", "cm-proj-ns"},
		},
		{
			name:      "configmaps: projectsornamespaces and obscure exclude",
			loi:       cmLOI,
			lo:        sqltypes.ListOptions{ProjectsOrNamespaces: projectFilter("p-abc"), ObscureNamespacesFilter: exclude},
			wantNames: []string{"cm-proj-ns"},
		},
		{
			name: "configmaps: combined with filter, sort and pagination",
			loi:  cmLOI,
			lo: sqltypes.ListOptions{
				SystemNamespacesFilter: exclude,
				Filters: []sqltypes.OrFilter{{Filters: []sqltypes.Filter{
					{Field: []string{"metadata", "name"}, Matches: []string{"cm-missing-ns"}, Op: sqltypes.NotEq},
				}}},
				SortList:   sqltypes.SortList{SortDirectives: []sqltypes.Sort{{Fields: []string{"metadata", "name"}, Order: sqltypes.DESC}}},
				Pagination: sqltypes.Pagination{PageSize: 2, Page: 1},
			},
			wantNames: []string{"cm-user-ns", "cm-u-plain"},
			wantTotal: 3,
		},
		{
			name:      "namespaces: system only and obscure exclude",
			loi:       nsLOI,
			lo:        sqltypes.ListOptions{SystemNamespacesFilter: only, ObscureNamespacesFilter: exclude},
			wantNames: []string{"kube-system", "cattle-fleet-system"},
		},
		{
			name:      "namespaces: system exclude",
			loi:       nsLOI,
			lo:        sqltypes.ListOptions{SystemNamespacesFilter: exclude},
			wantNames: []string{"user-ns", "u-plain", "proj-ns"},
		},
		{
			name:      "namespaces: obscure only",
			loi:       nsLOI,
			lo:        sqltypes.ListOptions{ObscureNamespacesFilter: only},
			wantNames: []string{"p-abc", "c-xyz"},
		},
		{
			name:      "nodes: filters are a no-op",
			loi:       nodeLOI,
			lo:        sqltypes.ListOptions{SystemNamespacesFilter: only, ObscureNamespacesFilter: exclude},
			wantNames: []string{"node-1", "node-2"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			list, total, _, _, err := tt.loi.ListByOptions(ctx, &tt.lo, []partition.Partition{{All: true}}, "")
			require.NoError(t, err)
			names := make([]string, 0, len(list.Items))
			for _, item := range list.Items {
				names = append(names, item.GetName())
			}
			if tt.lo.Pagination.PageSize > 0 {
				assert.Equal(t, tt.wantNames, names)
			} else {
				assert.ElementsMatch(t, tt.wantNames, names)
			}
			if tt.wantTotal > 0 {
				assert.Equal(t, tt.wantTotal, total)
			} else {
				assert.Equal(t, len(tt.wantNames), total)
			}
		})
	}

	t.Run("configmaps: summary respects namespace filters", func(t *testing.T) {
		lo := sqltypes.ListOptions{
			SystemNamespacesFilter:  only,
			ObscureNamespacesFilter: exclude,
			SummaryFieldList:        sqltypes.SummaryFieldList{{"metadata", "namespace"}},
			SummaryOnly:             true,
		}
		_, _, summary, _, err := cmLOI.ListByOptions(ctx, &lo, []partition.Partition{{All: true}}, "")
		require.NoError(t, err)
		require.NotNil(t, summary)
		require.Len(t, summary.SummaryItems, 1)
		assert.Equal(t, map[string]types.SummaryWithBreakdown{
			"kube-system":         {Total: 1},
			"cattle-fleet-system": {Total: 1},
		}, summary.SummaryItems[0].Counts)
	})
}
