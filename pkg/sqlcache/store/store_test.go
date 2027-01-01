/*
Copyright 2023 SUSE LLC

Adapted from client-go, Copyright 2014 The Kubernetes Authors.
*/

package store

// Mocks for this test are generated with the following command.
//go:generate go tool -modfile ../../../gotools/mockgen/go.mod mockgen --build_flags=--mod=mod -package store -destination ./db_mocks_test.go github.com/rancher/steve/pkg/sqlcache/db Rows,Client,TxClient,Stmt

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/rancher/steve/pkg/sqlcache/db"
	"github.com/rancher/steve/pkg/sqlcache/sqltypes"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/cache"
)

func testStoreKeyFunc(obj interface{}) (string, error) {
	return obj.(testStoreObject).Id, nil
}

type testStoreObject struct {
	Id  string
	Val string
}

func TestAdd(t *testing.T) {
	type testCase struct {
		description string
		test        func(t *testing.T, shouldEncrypt bool)
	}

	testObject := testStoreObject{Id: "something", Val: "a"}
	testObjectSerialized := db.SerializedObject{Bytes: []byte("testobject")}
	testObjectSerializedEncrypted := db.SerializedObject{Bytes: []byte("testobject"), Nonce: []byte("nonce"), KeyID: 5}
	getExpectedObj := func(shouldEncrypt bool) db.SerializedObject {
		if shouldEncrypt {
			return testObjectSerializedEncrypted
		}
		return testObjectSerialized
	}

	var tests []testCase

	// Tests with shouldEncryptSet to false
	tests = append(tests, testCase{description: "Add with no DB client errors", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)

		expectedObj := getExpectedObj(shouldEncrypt)
		c.EXPECT().Serialize(testObject, shouldEncrypt).Return(expectedObj, nil)
		c.EXPECT().Upsert(txC, store.upsertStmt, "something", expectedObj).Return(nil)
		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err != nil {
					t.Fail()
				}
			})

		err := store.Add(testObject)
		assert.Nil(t, err)
	},
	})

	tests = append(tests, testCase{description: "Add with no DB client errors and an afterAdd function", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)

		expectedObj := getExpectedObj(shouldEncrypt)
		c.EXPECT().Serialize(testObject, shouldEncrypt).Return(expectedObj, nil)
		c.EXPECT().Upsert(txC, store.upsertStmt, "something", expectedObj).Return(nil)
		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err != nil {
					t.Fail()
				}
			})

		var count int
		store.afterAdd = append(store.afterAdd, func(key string, object any, tx db.TxClient) error {
			count++
			return nil
		})
		err := store.Add(testObject)
		assert.Nil(t, err)
		assert.Equal(t, count, 1)
	},
	})

	tests = append(tests, testCase{description: "Add with no DB client errors and an afterAdd function that returns error", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)

		expectedObj := getExpectedObj(shouldEncrypt)
		c.EXPECT().Serialize(testObject, shouldEncrypt).Return(expectedObj, nil)
		c.EXPECT().Upsert(txC, store.upsertStmt, "something", expectedObj).Return(nil)
		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(fmt.Errorf("error")).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err == nil {
					t.Fail()
				}
			})

		store.afterAdd = append(store.afterAdd, func(key string, object any, txC db.TxClient) error {
			return fmt.Errorf("error")
		})
		err := store.Add(testObject)
		assert.NotNil(t, err)
	},
	})

	tests = append(tests, testCase{description: "Add with DB client WithTransaction error", test: func(t *testing.T, shouldEncrypt bool) {
		c, _ := SetupMockDB(t)
		c.EXPECT().Serialize(testObject, shouldEncrypt).Return(getExpectedObj(shouldEncrypt), nil)
		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(fmt.Errorf("failed"))

		store := SetupStore(t, c, shouldEncrypt)
		err := store.Add(testObject)
		assert.NotNil(t, err)
	}})

	tests = append(tests, testCase{description: "Add with DB client Upsert() error", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		expectedObj := getExpectedObj(shouldEncrypt)
		c.EXPECT().Serialize(testObject, shouldEncrypt).Return(expectedObj, nil)
		c.EXPECT().Upsert(txC, store.upsertStmt, "something", expectedObj).Return(fmt.Errorf("failed"))
		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(fmt.Errorf("failed")).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err == nil {
					t.Fail()
				}
			})
		err := store.Add(testObject)
		assert.NotNil(t, err)
	}})

	tests = append(tests, testCase{description: "Add with DB client Commit() error", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)

		expectedObj := getExpectedObj(shouldEncrypt)
		c.EXPECT().Serialize(testObject, shouldEncrypt).Return(expectedObj, nil)
		c.EXPECT().Upsert(txC, store.upsertStmt, "something", expectedObj).Return(nil)
		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(fmt.Errorf("failed")).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err != nil {
					t.Fail()
				}
			})

		err := store.Add(testObject)
		assert.NotNil(t, err)
	}})

	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) { test.test(t, false) })
		t.Run(fmt.Sprintf("%s with encryption", test.description), func(t *testing.T) { test.test(t, true) })
	}
}

// Update updates the given object in the accumulator associated with the given object's key
func TestUpdate(t *testing.T) {
	type testCase struct {
		description string
		test        func(t *testing.T, shouldEncrypt bool)
	}

	testObject := testStoreObject{Id: "something", Val: "a"}
	testObjectSerialized := db.SerializedObject{Bytes: []byte("testobject")}
	testObjectSerializedEncrypted := db.SerializedObject{Bytes: []byte("testobject"), Nonce: []byte("nonce"), KeyID: 5}
	getExpectedObj := func(shouldEncrypt bool) db.SerializedObject {
		if shouldEncrypt {
			return testObjectSerializedEncrypted
		}
		return testObjectSerialized
	}

	var tests []testCase

	// Tests with shouldEncryptSet to false
	tests = append(tests, testCase{description: "Update with no DB client errors", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)

		expectedObj := getExpectedObj(shouldEncrypt)
		c.EXPECT().Serialize(testObject, shouldEncrypt).Return(expectedObj, nil)
		c.EXPECT().Upsert(txC, store.upsertStmt, "something", expectedObj).Return(nil)
		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err != nil {
					t.Fail()
				}
			})
		err := store.Update(testObject)
		assert.Nil(t, err)
	},
	})

	tests = append(tests, testCase{description: "Update with no DB client errors and an afterUpdate function", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)

		expectedObj := getExpectedObj(shouldEncrypt)
		c.EXPECT().Serialize(testObject, shouldEncrypt).Return(expectedObj, nil)
		c.EXPECT().Upsert(txC, store.upsertStmt, "something", expectedObj).Return(nil)
		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err != nil {
					t.Fail()
				}
			})

		var count int
		store.afterUpdate = append(store.afterUpdate, func(key string, object any, txC db.TxClient) error {
			count++
			return nil
		})
		err := store.Update(testObject)
		assert.Nil(t, err)
		assert.Equal(t, count, 1)
	},
	})

	tests = append(tests, testCase{description: "Update with no DB client errors and an afterUpdate function that returns error", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)

		expectedObj := getExpectedObj(shouldEncrypt)
		c.EXPECT().Serialize(testObject, shouldEncrypt).Return(expectedObj, nil)
		c.EXPECT().Upsert(txC, store.upsertStmt, "something", expectedObj).Return(nil)

		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(fmt.Errorf("error")).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err == nil {
					t.Fail()
				}
			})

		store.afterUpdate = append(store.afterUpdate, func(key string, object any, txC db.TxClient) error {
			return fmt.Errorf("error")
		})
		err := store.Update(testObject)
		assert.NotNil(t, err)
	},
	})

	tests = append(tests, testCase{description: "Update with DB client WithTransaction returning error", test: func(t *testing.T, shouldEncrypt bool) {
		c, _ := SetupMockDB(t)

		c.EXPECT().Serialize(testObject, shouldEncrypt).Return(getExpectedObj(shouldEncrypt), nil)
		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(fmt.Errorf("error"))

		store := SetupStore(t, c, shouldEncrypt)
		err := store.Update(testObject)
		assert.NotNil(t, err)
	}})

	tests = append(tests, testCase{description: "Update with DB client Upsert() error", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)

		expectedObj := getExpectedObj(shouldEncrypt)
		c.EXPECT().Serialize(testObject, shouldEncrypt).Return(expectedObj, nil)
		c.EXPECT().Upsert(txC, store.upsertStmt, "something", expectedObj).Return(fmt.Errorf("failed"))
		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(fmt.Errorf("error")).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err == nil {
					t.Fail()
				}
			})
		err := store.Update(testObject)
		assert.NotNil(t, err)
	}})

	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) { test.test(t, false) })
		t.Run(fmt.Sprintf("%s with encryption", test.description), func(t *testing.T) { test.test(t, true) })
	}
}

// Delete deletes the given object from the accumulator associated with the given object's key
func TestDelete(t *testing.T) {
	type testCase struct {
		description string
		test        func(t *testing.T, shouldEncrypt bool)
	}

	testObject := testStoreObject{Id: "something", Val: "a"}

	var tests []testCase

	// Tests with shouldEncryptSet to false
	tests = append(tests, testCase{description: "Delete with no DB client errors", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		stmt := NewMockStmt(gomock.NewController(t))
		txC.EXPECT().Stmt(store.deleteStmt).Return(stmt)
		stmt.EXPECT().Exec(testObject.Id).Return(nil, nil)

		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err != nil {
					t.Fail()
				}
			})

		err := store.Delete(testObject)
		assert.Nil(t, err)
	},
	})
	tests = append(tests, testCase{description: "Delete with DB client WithTransaction returning error", test: func(t *testing.T, shouldEncrypt bool) {
		c, _ := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(fmt.Errorf("error"))
		err := store.Delete(testObject)
		assert.NotNil(t, err)
	},
	})
	tests = append(tests, testCase{description: "Delete with TX client Exec() error", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		stmt := NewMockStmt(gomock.NewController(t))
		txC.EXPECT().Stmt(store.deleteStmt).Return(stmt)
		stmt.EXPECT().Exec(testObject.Id).Return(nil, fmt.Errorf("error"))

		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(fmt.Errorf("error")).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err == nil {
					t.Fail()
				}
			})

		err := store.Delete(testObject)
		assert.NotNil(t, err)
	},
	})
	tests = append(tests, testCase{description: "Delete with DB client Commit() error", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		stmt := NewMockStmt(gomock.NewController(t))
		txC.EXPECT().Stmt(store.deleteStmt).Return(stmt)
		stmt.EXPECT().Exec(testObject.Id).Return(nil, nil)

		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(fmt.Errorf("error")).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err != nil {
					t.Fail()
				}
			})

		err := store.Delete(testObject)
		assert.NotNil(t, err)
	},
	})
	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) { test.test(t, false) })
		t.Run(fmt.Sprintf("%s with encryption", test.description), func(t *testing.T) { test.test(t, true) })
	}
}

// TestDeleteTombstone verifies that Store.Delete honors the cache.Store
// contract for cache.DeletedFinalStateUnknown wrappers, which the reflector
// hands to Delete on missed-delete relists. See rancher/rancher#55228:
// before the fix the wrapper reached the after-delete hook's meta.Accessor
// call, the hook errored, and the whole DELETE transaction rolled back —
// so the row survived in the SQLite cache as stale data.
func TestDeleteTombstone(t *testing.T) {
	testObject := testStoreObject{Id: "something", Val: "a"}

	t.Run("tombstone with payload — unwraps and deletes", func(t *testing.T) {
		c, txC := SetupMockDB(t)
		store := setupTombstoneStore(t, c)

		var hookSawKey string
		var hookSawObj any
		store.RegisterAfterDelete(func(key string, obj any, _ db.TxClient) error {
			hookSawKey = key
			hookSawObj = obj
			return nil
		})

		stmt := NewMockStmt(gomock.NewController(t))
		txC.EXPECT().Stmt(store.deleteStmt).Return(stmt)
		stmt.EXPECT().Exec(testObject.Id).Return(nil, nil)
		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(_ context.Context, _ bool, f db.WithTransactionFunction) {
				require.NoError(t, f(txC))
			})

		tombstone := cache.DeletedFinalStateUnknown{Key: testObject.Id, Obj: testObject}
		require.NoError(t, store.Delete(tombstone))
		require.Equal(t, testObject.Id, hookSawKey)
		require.Equal(t, testObject, hookSawObj,
			"after-delete hook must see the unwrapped object, not the tombstone wrapper")
	})

	t.Run("tombstone with nil payload — short-circuits", func(t *testing.T) {
		c, _ := SetupMockDB(t)
		store := setupTombstoneStore(t, c)

		hookCalled := false
		store.RegisterAfterDelete(func(string, any, db.TxClient) error {
			hookCalled = true
			return nil
		})
		// No EXPECT on WithTransaction — gomock will fail the test if Delete
		// reaches the SQL path at all.

		tombstone := cache.DeletedFinalStateUnknown{Key: "ghost", Obj: nil}
		require.NoError(t, store.Delete(tombstone))
		require.False(t, hookCalled, "after-delete hook must not run for a nil-payload tombstone")
	})
}

// setupTombstoneStore is a SetupStore variant whose keyFunc handles
// cache.DeletedFinalStateUnknown (matching the real DeletionHandling
// MetaNamespaceKeyFunc that production callers use).
func setupTombstoneStore(t *testing.T, client *MockClient) *Store {
	name := "testStoreObject"
	gvk := schema.GroupVersionKind{Group: "", Version: "v1", Kind: name}
	keyFunc := func(obj any) (string, error) {
		if t, ok := obj.(cache.DeletedFinalStateUnknown); ok {
			return t.Key, nil
		}
		return obj.(testStoreObject).Id, nil
	}
	s, err := NewStore(context.Background(), testStoreObject{}, keyFunc, client, false, gvk, name, nil, nil)
	require.NoError(t, err)
	return s
}

// List returns a list of all the currently non-empty accumulators
func TestList(t *testing.T) {
	type testCase struct {
		description string
		test        func(t *testing.T, shouldEncrypt bool)
	}

	testObject := testStoreObject{Id: "something", Val: "a"}

	var tests []testCase

	tests = append(tests, testCase{description: "List with no DB client errors and no items", test: func(t *testing.T, shouldEncrypt bool) {
		c, _ := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		r := &sql.Rows{}
		c.EXPECT().QueryForRows(context.Background(), store.listStmt).Return(r, nil)
		c.EXPECT().ReadObjects(r, reflect.TypeOf(testObject)).Return([]any{}, nil)
		items := store.List()
		assert.Len(t, items, 0)
	},
	})
	tests = append(tests, testCase{description: "List with no DB client errors and some items", test: func(t *testing.T, shouldEncrypt bool) {
		c, _ := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		fakeItemsToReturn := []any{"something1", 2, false}
		r := &sql.Rows{}
		c.EXPECT().QueryForRows(context.Background(), store.listStmt).Return(r, nil)
		c.EXPECT().ReadObjects(r, reflect.TypeOf(testObject)).Return(fakeItemsToReturn, nil)
		items := store.List()
		assert.Equal(t, fakeItemsToReturn, items)
	},
	})
	tests = append(tests, testCase{description: "List with DB client ReadObjects() error", test: func(t *testing.T, shouldEncrypt bool) {
		c, _ := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		r := &sql.Rows{}
		c.EXPECT().QueryForRows(context.Background(), store.listStmt).Return(r, nil)
		c.EXPECT().ReadObjects(r, reflect.TypeOf(testObject)).Return(nil, fmt.Errorf("error"))
		defer func() {
			recover()
		}()
		_ = store.List()
		assert.Fail(t, "Store list should panic when ReadObjects returns an error")
	},
	})
	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) { test.test(t, false) })
		t.Run(fmt.Sprintf("%s with encryption", test.description), func(t *testing.T) { test.test(t, true) })
	}
}

// ListKeys returns a list of all the keys currently associated with non-empty accumulators
func TestListKeys(t *testing.T) {
	type testCase struct {
		description string
		test        func(t *testing.T, shouldEncrypt bool)
	}

	var tests []testCase

	tests = append(tests, testCase{description: "ListKeys with no DB client errors and some items", test: func(t *testing.T, shouldEncrypt bool) {
		c, _ := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		r := &sql.Rows{}
		c.EXPECT().QueryForRows(context.Background(), store.listKeysStmt).Return(r, nil)
		c.EXPECT().ReadStrings(r).Return([]string{"a", "b", "c"}, nil)
		keys := store.ListKeys()
		assert.Len(t, keys, 3)
	},
	})

	tests = append(tests, testCase{description: "ListKeys with DB client ReadStrings() error", test: func(t *testing.T, shouldEncrypt bool) {
		c, _ := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		r := &sql.Rows{}
		c.EXPECT().QueryForRows(context.Background(), store.listKeysStmt).Return(r, nil)
		c.EXPECT().ReadStrings(r).Return(nil, fmt.Errorf("error"))
		keys := store.ListKeys()
		assert.Len(t, keys, 0)
	},
	})
	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) { test.test(t, false) })
		t.Run(fmt.Sprintf("%s with encryption", test.description), func(t *testing.T) { test.test(t, true) })
	}
}

// Get returns the accumulator associated with the given object's key
func TestGet(t *testing.T) {
	type testCase struct {
		description string
		test        func(t *testing.T, shouldEncrypt bool)
	}

	var tests []testCase
	testObject := testStoreObject{Id: "something", Val: "a"}
	tests = append(tests, testCase{description: "Get with no DB client errors and object exists", test: func(t *testing.T, shouldEncrypt bool) {
		c, _ := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		r := &sql.Rows{}
		c.EXPECT().QueryForRows(context.Background(), store.getStmt, testObject.Id).Return(r, nil)
		c.EXPECT().ReadObjects(r, reflect.TypeOf(testObject)).Return([]any{testObject}, nil)
		item, exists, err := store.Get(testObject)
		assert.Nil(t, err)
		assert.Equal(t, item, testObject)
		assert.True(t, exists)
	},
	})
	tests = append(tests, testCase{description: "Get with no DB client errors and object does not exist", test: func(t *testing.T, shouldEncrypt bool) {
		c, _ := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		r := &sql.Rows{}
		c.EXPECT().QueryForRows(context.Background(), store.getStmt, testObject.Id).Return(r, nil)
		c.EXPECT().ReadObjects(r, reflect.TypeOf(testObject)).Return([]any{}, nil)
		item, exists, err := store.Get(testObject)
		assert.Nil(t, err)
		assert.Equal(t, item, nil)
		assert.False(t, exists)
	},
	})
	tests = append(tests, testCase{description: "Get with DB client ReadObjects() error", test: func(t *testing.T, shouldEncrypt bool) {
		c, _ := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		r := &sql.Rows{}
		c.EXPECT().QueryForRows(context.Background(), store.getStmt, testObject.Id).Return(r, nil)
		c.EXPECT().ReadObjects(r, reflect.TypeOf(testObject)).Return(nil, fmt.Errorf("error"))
		_, _, err := store.Get(testObject)
		assert.NotNil(t, err)
	},
	})
	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) { test.test(t, false) })
		t.Run(fmt.Sprintf("%s with encryption", test.description), func(t *testing.T) { test.test(t, true) })
	}
}

// GetByKey returns the accumulator associated with the given key
func TestGetByKey(t *testing.T) {
	type testCase struct {
		description string
		test        func(t *testing.T, shouldEncrypt bool)
	}

	var tests []testCase
	testObject := testStoreObject{Id: "something", Val: "a"}
	tests = append(tests, testCase{description: "GetByKey with no DB client errors and item exists", test: func(t *testing.T, shouldEncrypt bool) {
		c, _ := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		r := &sql.Rows{}
		c.EXPECT().QueryForRows(context.Background(), store.getStmt, testObject.Id).Return(r, nil)
		c.EXPECT().ReadObjects(r, reflect.TypeOf(testObject)).Return([]any{testObject}, nil)
		item, exists, err := store.GetByKey(testObject.Id)
		assert.Nil(t, err)
		assert.Equal(t, item, testObject)
		assert.True(t, exists)
	},
	})
	tests = append(tests, testCase{description: "GetByKey with no DB client errors and item does not exist", test: func(t *testing.T, shouldEncrypt bool) {
		c, _ := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		r := &sql.Rows{}
		c.EXPECT().QueryForRows(context.Background(), store.getStmt, testObject.Id).Return(r, nil)
		c.EXPECT().ReadObjects(r, reflect.TypeOf(testObject)).Return([]any{}, nil)
		item, exists, err := store.GetByKey(testObject.Id)
		assert.Nil(t, err)
		assert.Equal(t, nil, item)
		assert.False(t, exists)
	},
	})
	tests = append(tests, testCase{description: "GetByKey with DB client ReadObjects() error", test: func(t *testing.T, shouldEncrypt bool) {
		c, _ := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		r := &sql.Rows{}
		c.EXPECT().QueryForRows(context.Background(), store.getStmt, testObject.Id).Return(r, nil)
		c.EXPECT().ReadObjects(r, reflect.TypeOf(testObject)).Return(nil, fmt.Errorf("error"))
		_, _, err := store.GetByKey(testObject.Id)
		assert.NotNil(t, err)
	},
	})
	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) { test.test(t, false) })
		t.Run(fmt.Sprintf("%s with encryption", test.description), func(t *testing.T) { test.test(t, true) })
	}
}

// Replace will delete the contents of the store, using instead the
// given list. Store takes ownership of the list, you should not reference
// it after calling this function.
func TestReplace(t *testing.T) {
	type testCase struct {
		description string
		test        func(t *testing.T, shouldEncrypt bool)
	}

	var tests []testCase
	testObject := testStoreObject{Id: "something", Val: "a"}
	testObjectSerialized := db.SerializedObject{Bytes: []byte("testobject")}
	testObjectSerializedEncrypted := db.SerializedObject{Bytes: []byte("testobject"), Nonce: []byte("nonce"), KeyID: 5}
	getExpectedObj := func(shouldEncrypt bool) db.SerializedObject {
		if shouldEncrypt {
			return testObjectSerializedEncrypted
		}
		return testObjectSerialized
	}

	tests = append(tests, testCase{description: "Replace with no DB client errors and some items", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		stmt := NewMockStmt(gomock.NewController(t))

		txC.EXPECT().Stmt(store.deleteAllStmt).Return(stmt)
		stmt.EXPECT().Exec()

		expectedObj := getExpectedObj(shouldEncrypt)
		c.EXPECT().Serialize(testObject, shouldEncrypt).Return(expectedObj, nil)
		c.EXPECT().Upsert(txC, store.upsertStmt, testObject.Id, expectedObj)

		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err != nil {
					t.Fail()
				}
			})

		err := store.Replace([]any{testObject}, testObject.Id)
		assert.Nil(t, err)
	},
	})
	tests = append(tests, testCase{description: "Replace re-adds objects in input order", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		stmt := NewMockStmt(gomock.NewController(t))

		// Objects are intentionally not in key-sorted order; Replace must
		// preserve this exact order when re-adding them (regression for
		// rancher/rancher#56187, where map iteration shuffled the order).
		objs := []testStoreObject{
			{Id: "c", Val: "3"},
			{Id: "a", Val: "1"},
			{Id: "b", Val: "2"},
		}

		txC.EXPECT().Stmt(store.deleteAllStmt).Return(stmt)
		stmt.EXPECT().Exec()

		var addOrder []string
		store.RegisterAfterAdd(func(key string, _ any, _ db.TxClient) error {
			addOrder = append(addOrder, key)
			return nil
		})

		expectedObj := getExpectedObj(shouldEncrypt)
		for _, obj := range objs {
			c.EXPECT().Serialize(obj, shouldEncrypt).Return(expectedObj, nil)
			c.EXPECT().Upsert(txC, store.upsertStmt, obj.Id, expectedObj)
		}

		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				if err := f(txC); err != nil {
					t.Fail()
				}
			})

		input := make([]any, len(objs))
		for i := range objs {
			input[i] = objs[i]
		}
		err := store.Replace(input, "999")
		assert.Nil(t, err)
		assert.Equal(t, []string{"c", "a", "b"}, addOrder)
	},
	})
	tests = append(tests, testCase{description: "Replace sorts metav1.Object inputs by ascending numeric resourceVersion", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		store.keyFunc = cache.MetaNamespaceKeyFunc
		stmt := NewMockStmt(gomock.NewController(t))

		mkObj := func(name, rv string) *unstructured.Unstructured {
			u := &unstructured.Unstructured{}
			u.SetNamespace("default")
			u.SetName(name)
			u.SetResourceVersion(rv)
			return u
		}
		// Unsorted input with numeric RVs where lexicographical order would put
		// "10" and "100" before "9", plus a tie ("10") to verify stability.
		objs := []*unstructured.Unstructured{
			mkObj("rv-100", "100"),
			mkObj("rv-10-first", "10"),
			mkObj("rv-9", "9"),
			mkObj("rv-10-second", "10"),
			mkObj("rv-2", "2"),
		}

		txC.EXPECT().Stmt(store.deleteAllStmt).Return(stmt)
		stmt.EXPECT().Exec()

		var addOrder []string
		store.RegisterAfterAdd(func(key string, _ any, _ db.TxClient) error {
			addOrder = append(addOrder, key)
			return nil
		})

		expectedObj := getExpectedObj(shouldEncrypt)
		for _, obj := range objs {
			key, err := cache.MetaNamespaceKeyFunc(obj)
			require.NoError(t, err)
			c.EXPECT().Serialize(obj, shouldEncrypt).Return(expectedObj, nil)
			c.EXPECT().Upsert(txC, store.upsertStmt, key, expectedObj)
		}

		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				if err := f(txC); err != nil {
					t.Fail()
				}
			})

		input := make([]any, len(objs))
		for i := range objs {
			input[i] = objs[i]
		}
		err := store.Replace(input, "100")
		assert.Nil(t, err)
		assert.Equal(t, []string{
			"default/rv-2",
			"default/rv-9",
			"default/rv-10-first",
			"default/rv-10-second",
			"default/rv-100",
		}, addOrder)
	},
	})
	tests = append(tests, testCase{description: "Replace falls back to lexicographical ordering for non-numeric resourceVersions", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		store.keyFunc = cache.MetaNamespaceKeyFunc
		stmt := NewMockStmt(gomock.NewController(t))

		mkObj := func(name, rv string) *unstructured.Unstructured {
			u := &unstructured.Unstructured{}
			u.SetNamespace("default")
			u.SetName(name)
			u.SetResourceVersion(rv)
			return u
		}
		objs := []*unstructured.Unstructured{
			mkObj("c", "rv-c"),
			mkObj("a", "rv-a"),
			mkObj("b", "rv-b"),
		}

		txC.EXPECT().Stmt(store.deleteAllStmt).Return(stmt)
		stmt.EXPECT().Exec()

		var addOrder []string
		store.RegisterAfterAdd(func(key string, _ any, _ db.TxClient) error {
			addOrder = append(addOrder, key)
			return nil
		})

		expectedObj := getExpectedObj(shouldEncrypt)
		for _, obj := range objs {
			key, err := cache.MetaNamespaceKeyFunc(obj)
			require.NoError(t, err)
			c.EXPECT().Serialize(obj, shouldEncrypt).Return(expectedObj, nil)
			c.EXPECT().Upsert(txC, store.upsertStmt, key, expectedObj)
		}

		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				if err := f(txC); err != nil {
					t.Fail()
				}
			})

		input := make([]any, len(objs))
		for i := range objs {
			input[i] = objs[i]
		}
		err := store.Replace(input, "rv-c")
		assert.Nil(t, err)
		assert.Equal(t, []string{"default/a", "default/b", "default/c"}, addOrder)
	},
	})
	tests = append(tests, testCase{description: "Replace with no DB client errors and no items", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)

		stmt := NewMockStmt(gomock.NewController(t))
		txC.EXPECT().Stmt(store.deleteAllStmt).Return(stmt)
		stmt.EXPECT().Exec()

		expectedObj := getExpectedObj(shouldEncrypt)
		c.EXPECT().Serialize(testObject, shouldEncrypt).Return(expectedObj, nil)
		c.EXPECT().Upsert(txC, store.upsertStmt, testObject.Id, expectedObj)

		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err != nil {
					t.Fail()
				}
			})

		err := store.Replace([]any{testObject}, testObject.Id)
		assert.Nil(t, err)
	},
	})
	tests = append(tests, testCase{description: "Replace with DB client WithTransaction returning error", test: func(t *testing.T, shouldEncrypt bool) {
		c, _ := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		c.EXPECT().Serialize(testObject, shouldEncrypt).Return(getExpectedObj(shouldEncrypt), nil)
		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(fmt.Errorf("error"))

		err := store.Replace([]any{testObject}, testObject.Id)
		assert.NotNil(t, err)
	},
	})
	tests = append(tests, testCase{description: "Replace with DB client deleteAllStmt error", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)

		deleteAllStmt := NewMockStmt(gomock.NewController(t))

		c.EXPECT().Serialize(testObject, shouldEncrypt).Return(getExpectedObj(shouldEncrypt), nil)
		txC.EXPECT().Stmt(store.deleteAllStmt).Return(deleteAllStmt)
		deleteAllStmt.EXPECT().Exec().Return(nil, fmt.Errorf("error"))

		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(fmt.Errorf("error")).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err == nil {
					t.Fail()
				}
			})

		err := store.Replace([]any{testObject}, testObject.Id)
		assert.NotNil(t, err)
	},
	})
	tests = append(tests, testCase{description: "Replace with DB client Upsert() error", test: func(t *testing.T, shouldEncrypt bool) {
		c, txC := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		deleteAllStmt := NewMockStmt(gomock.NewController(t))

		txC.EXPECT().Stmt(store.deleteAllStmt).Return(deleteAllStmt)
		deleteAllStmt.EXPECT().Exec()

		expectedObj := getExpectedObj(shouldEncrypt)
		c.EXPECT().Serialize(testObject, shouldEncrypt).Return(expectedObj, nil)
		c.EXPECT().Upsert(txC, store.upsertStmt, testObject.Id, expectedObj).Return(fmt.Errorf("error"))

		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(fmt.Errorf("error")).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err == nil {
					t.Fail()
				}
			})

		err := store.Replace([]any{testObject}, testObject.Id)
		assert.NotNil(t, err)
	},
	})
	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) { test.test(t, false) })
		t.Run(fmt.Sprintf("%s with encryption", test.description), func(t *testing.T) { test.test(t, true) })
	}
}

// Resync is meaningless in the terms appearing here but has
// meaning in some implementations that have non-trivial
// additional behavior (e.g., DeltaFIFO).
func TestResync(t *testing.T) {
	type testCase struct {
		description string
		test        func(t *testing.T, shouldEncrypt bool)
	}

	var tests []testCase
	tests = append(tests, testCase{description: "Resync shouldn't call the client, panic, or do anything else", test: func(t *testing.T, shouldEncrypt bool) {
		c, _ := SetupMockDB(t)
		store := SetupStore(t, c, shouldEncrypt)
		err := store.Resync()
		assert.Nil(t, err)
	},
	})
	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) { test.test(t, false) })
		t.Run(fmt.Sprintf("%s with encryption", test.description), func(t *testing.T) { test.test(t, true) })
	}
}

type StringMatcher struct {
	expected string
}

var ptn = regexp.MustCompile(`\s\s+`)

func dropWhiteSpace(s string) string {
	s1 := strings.TrimSpace(s)
	s2 := strings.ReplaceAll(s1, "\n", " ")
	s3 := strings.ReplaceAll(s2, "\r", " ")
	return ptn.ReplaceAllString(s3, " ")
}

func (m StringMatcher) Matches(x any) bool {
	s, ok := x.(string)
	if !ok {
		return false
	}
	return dropWhiteSpace(s) == m.expected
}

func (m StringMatcher) String() string {
	return m.expected
}

func WSIgnoringMatcher(expected string) gomock.Matcher {
	return StringMatcher{
		expected: dropWhiteSpace(expected),
	}
}

func TestAddWithOneUpdate(t *testing.T) {
	type testCase struct {
		description    string
		updateExternal bool
		updateSelf     bool
	}
	testObject := testStoreObject{Id: "testStoreObject", Val: "a"}
	testObjectSerialized := db.SerializedObject{Bytes: []byte("testobject")}
	var tests []testCase
	tests = append(tests,
		testCase{description: "Add external update",
			updateExternal: true,
			updateSelf:     false,
		})
	tests = append(tests,
		testCase{description: "Add self update",
			updateExternal: false,
			updateSelf:     true,
		})
	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) {
			c, txC := SetupMockDB(t)
			store := SetupStoreWithExternalDependencies(t, c, test.updateExternal, test.updateSelf)

			c.EXPECT().Serialize(testObject, false).Return(testObjectSerialized, nil)
			c.EXPECT().Upsert(txC, store.upsertStmt, "testStoreObject", testObjectSerialized).Return(nil)
			c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
				func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
					err := f(txC)
					if err != nil {
						t.Fail()
					}
				}).Times(2)
			rawStmt := `SELECT DISTINCT f.key, ex2."spec.displayName" FROM "_v1_Namespace_fields" f
				LEFT OUTER JOIN "_v1_Namespace_labels" lt0 ON f.key = lt0.key
				JOIN "management.cattle.io_v3_Project_fields" ex2 ON (lt0.value = ex2."metadata.name")
				WHERE (lt0.label = "field.cattle.io/projectId") AND f."spec.displayName" != ex2."spec.displayName"`
			txC.EXPECT().Query(gomock.Any(), WSIgnoringMatcher(rawStmt))
			c.EXPECT().ReadStringsN(gomock.Any(), 2).Return([][]string{{"lego.cattle.io/fields1", "moose1"}}, nil)
			// Override check:
			rawStmt2 := `SELECT f."spec.displayName" FROM  "_v1_Namespace_fields" f WHERE f.key = ?`
			txC.EXPECT().Query(gomock.Any(), WSIgnoringMatcher(rawStmt2), gomock.Any())
			c.EXPECT().ReadStrings(gomock.Any())

			rawStmt2a := `UPDATE "_v1_Namespace_fields" SET "spec.displayName" = ? WHERE key = ?`
			txC.EXPECT().Exec(rawStmt2a, "moose1", "lego.cattle.io/fields1")

			rawStmt3 := `SELECT DISTINCT f.key, ex2."spec.projectName" FROM "_v1_Pods_fields" f
			JOIN "provisioner.cattle.io_v3_Cluster_fields" ex2 ON f."field.cattle.io/fixer" = ex2."metadata.name"
			WHERE f."spec.projectName" != ex2."spec.projectName"`
			txC.EXPECT().Query(gomock.Any(), WSIgnoringMatcher(rawStmt3))

			c.EXPECT().ReadStringsN(gomock.Any(), 2).Return([][]string{{"lego.cattle.io/fields2", "moose2"}}, nil)
			// Override check:
			rawStmt2 = `SELECT f."spec.projectName" FROM  "_v1_Pods_fields" f WHERE f.key = ?`
			txC.EXPECT().Query(gomock.Any(), WSIgnoringMatcher(rawStmt2), gomock.Any())
			c.EXPECT().ReadStrings(gomock.Any())

			rawStmt4 := `UPDATE "_v1_Pods_fields" SET "spec.projectName" = ? WHERE key = ?`
			txC.EXPECT().Exec(rawStmt4, "moose2", "lego.cattle.io/fields2")

			err := store.Add(testObject)
			assert.Nil(t, err)
		})
	}
}

func TestAddWithExternalUpdates(t *testing.T) {
	type testCase struct {
		description string
		test        func(t *testing.T)
	}
	testObject := testStoreObject{Id: "testStoreObject", Val: "a"}
	testObjectSerialized := db.SerializedObject{Bytes: []byte("testobject")}
	var tests []testCase
	tests = append(tests, testCase{description: "Add with no DB client errors", test: func(t *testing.T) {
		c, txC := SetupMockDB(t)
		store := SetupStoreWithExternalDependencies(t, c, true, false)

		c.EXPECT().Serialize(testObject, false).Return(testObjectSerialized, nil)
		c.EXPECT().Upsert(txC, store.upsertStmt, "testStoreObject", testObjectSerialized).Return(nil)
		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err != nil {
					t.Fail()
				}
			}).Times(2)
		rawStmt := `SELECT DISTINCT f.key, ex2."spec.displayName" FROM "_v1_Namespace_fields" f
			LEFT OUTER JOIN "_v1_Namespace_labels" lt0 ON f.key = lt0.key
			JOIN "management.cattle.io_v3_Project_fields" ex2 ON (lt0.value = ex2."metadata.name")
			WHERE (lt0.label = "field.cattle.io/projectId") AND f."spec.displayName" != ex2."spec.displayName"`
		txC.EXPECT().Query(gomock.Any(), WSIgnoringMatcher(rawStmt))
		c.EXPECT().ReadStringsN(gomock.Any(), 2).Return([][]string{{"lego.cattle.io/fields1", "moose1"}}, nil)

		// Override check:
		rawStmt1b := `SELECT f."spec.displayName" FROM  "_v1_Namespace_fields" f WHERE f.key = ?`
		txC.EXPECT().Query(gomock.Any(), WSIgnoringMatcher(rawStmt1b), "lego.cattle.io/fields1")
		c.EXPECT().ReadStrings(gomock.Any()).Return([]string{"flipper"}, nil)

		rawStmt2 := `UPDATE "_v1_Namespace_fields" SET "spec.displayName" = ? WHERE key = ?`
		txC.EXPECT().Exec(rawStmt2, "moose1", "lego.cattle.io/fields1")

		rawStmt3 := `SELECT DISTINCT f.key, ex2."spec.projectName"
         FROM "_v1_Pods_fields" f JOIN "provisioner.cattle.io_v3_Cluster_fields" ex2
         ON f."field.cattle.io/fixer" = ex2."metadata.name"
         WHERE f."spec.projectName" != ex2."spec.projectName"`
		txC.EXPECT().Query(gomock.Any(), WSIgnoringMatcher(rawStmt3))
		c.EXPECT().ReadStringsN(gomock.Any(), 2).Return([][]string{{"lego.cattle.io/fields2", "moose2"}}, nil)

		// Override check:
		rawStmt3b := `SELECT f."spec.projectName" FROM  "_v1_Pods_fields" f WHERE f.key = ?`
		txC.EXPECT().Query(gomock.Any(), WSIgnoringMatcher(rawStmt3b), "lego.cattle.io/fields2")
		c.EXPECT().ReadStrings(gomock.Any()).Return([]string{"snorkel"}, nil)

		rawStmt4 := `UPDATE "_v1_Pods_fields" SET "spec.projectName" = ? WHERE key = ?`
		txC.EXPECT().Exec(rawStmt4, "moose2", "lego.cattle.io/fields2")

		err := store.Add(testObject)
		assert.Nil(t, err)
	},
	})

	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) {
			test.test(t)
		})
	}
}

func TestAddWithSelfUpdates(t *testing.T) {
	type testCase struct {
		description string
		test        func(t *testing.T)
	}
	testObject := testStoreObject{Id: "testStoreObject", Val: "a"}
	testObjectSerialized := db.SerializedObject{Bytes: []byte("testobject")}
	var tests []testCase
	tests = append(tests, testCase{description: "Add with no DB client errors", test: func(t *testing.T) {
		c, txC := SetupMockDB(t)
		store := SetupStoreWithExternalDependencies(t, c, false, true)

		c.EXPECT().Serialize(testObject, false).Return(testObjectSerialized, nil)
		c.EXPECT().Upsert(txC, store.upsertStmt, "testStoreObject", testObjectSerialized).Return(nil)
		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err != nil {
					t.Fail()
				}
			}).Times(2)
		rawStmt := `SELECT DISTINCT f.key, ex2."spec.displayName" FROM "_v1_Namespace_fields" f
	LEFT OUTER JOIN "_v1_Namespace_labels" lt0 ON f.key = lt0.key
	JOIN "management.cattle.io_v3_Project_fields" ex2 ON (lt0.value = ex2."metadata.name")
	WHERE (lt0.label = "field.cattle.io/projectId") AND f."spec.displayName" != ex2."spec.displayName"`
		txC.EXPECT().Query(gomock.Any(), WSIgnoringMatcher(rawStmt))
		c.EXPECT().ReadStringsN(gomock.Any(), 2).Return([][]string{{"lego.cattle.io/fields1", "moose1"}}, nil)

		// Override check:
		rawStmt1b := `SELECT f."spec.displayName" FROM  "_v1_Namespace_fields" f WHERE f.key = ?`
		txC.EXPECT().Query(gomock.Any(), WSIgnoringMatcher(rawStmt1b), "lego.cattle.io/fields1")
		c.EXPECT().ReadStrings(gomock.Any()).Return([]string{"flipper"}, nil)

		rawStmt2 := `UPDATE "_v1_Namespace_fields" SET "spec.displayName" = ? WHERE key = ?`
		txC.EXPECT().Exec(rawStmt2, "moose1", "lego.cattle.io/fields1")

		rawStmt3 := `SELECT DISTINCT f.key, ex2."spec.projectName"
         FROM "_v1_Pods_fields" f JOIN "provisioner.cattle.io_v3_Cluster_fields" ex2
         ON f."field.cattle.io/fixer" = ex2."metadata.name"
         WHERE f."spec.projectName" != ex2."spec.projectName"`
		txC.EXPECT().Query(gomock.Any(), WSIgnoringMatcher(rawStmt3))
		c.EXPECT().ReadStringsN(gomock.Any(), 2).Return([][]string{{"field.cattle.io/fixer", "moose1"}}, nil)

		// Override check:
		rawStmt3b := `SELECT f."spec.projectName" FROM  "_v1_Pods_fields" f WHERE f.key = ?`
		txC.EXPECT().Query(gomock.Any(), WSIgnoringMatcher(rawStmt3b), "field.cattle.io/fixer")
		c.EXPECT().ReadStrings(gomock.Any()).Return([]string{"snorkel"}, nil)

		rawStmt4 := `UPDATE "_v1_Pods_fields" SET "spec.projectName" = ? WHERE key = ?`
		txC.EXPECT().Exec(rawStmt4, "moose1", "field.cattle.io/fixer")

		err := store.Add(testObject)
		assert.Nil(t, err)
	},
	})

	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) {
			test.test(t)
		})
	}
}

func TestAddWithBothUpdates(t *testing.T) {
	type testCase struct {
		description string
		test        func(t *testing.T)
	}
	testObject := testStoreObject{Id: "testStoreObject", Val: "a"}
	testObjectSerialized := db.SerializedObject{Bytes: []byte("testobject")}
	var tests []testCase
	tests = append(tests, testCase{description: "Update both external and self", test: func(t *testing.T) {
		c, txC := SetupMockDB(t)
		store := SetupStoreWithExternalDependencies(t, c, true, true)

		rawStmt := `SELECT DISTINCT f.key, ex2."spec.displayName" FROM "_v1_Namespace_fields" f
			LEFT OUTER JOIN "_v1_Namespace_labels" lt0 ON f.key = lt0.key
			JOIN "management.cattle.io_v3_Project_fields" ex2 ON (lt0.value = ex2."metadata.name")
			WHERE (lt0.label = "field.cattle.io/projectId") AND f."spec.displayName" != ex2."spec.displayName"`
		rawStmt3 := `SELECT DISTINCT f.key, ex2."spec.projectName" FROM "_v1_Pods_fields" f
			JOIN "provisioner.cattle.io_v3_Cluster_fields" ex2 ON f."field.cattle.io/fixer" = ex2."metadata.name"
			WHERE f."spec.projectName" != ex2."spec.projectName"`

		c.EXPECT().Serialize(testObject, false).Return(testObjectSerialized, nil)
		c.EXPECT().Upsert(txC, store.upsertStmt, "testStoreObject", testObjectSerialized).Return(nil)
		c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
			func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
				err := f(txC)
				if err != nil {
					t.Fail()
				}
			})
		for range 2 {
			c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
				func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
					err := f(txC)
					if err != nil {
						t.Fail()
					}
				})
			// Reads run on the transaction's own connection, not the pool:
			// a pooled Prepare here can deadlock the write transaction.
			txC.EXPECT().Query(gomock.Any(), WSIgnoringMatcher(rawStmt))
			c.EXPECT().ReadStringsN(gomock.Any(), 2).Return([][]string{{"lego.cattle.io/fields1", "moose1"}}, nil)
			// Override check:
			rawStmt2 := `SELECT f."spec.displayName" FROM  "_v1_Namespace_fields" f WHERE f.key = ?`
			txC.EXPECT().Query(gomock.Any(), WSIgnoringMatcher(rawStmt2), "lego.cattle.io/fields1")
			c.EXPECT().ReadStrings(gomock.Any())

			rawStmt2a := `UPDATE "_v1_Namespace_fields" SET "spec.displayName" = ? WHERE key = ?`
			txC.EXPECT().Exec(rawStmt2a, "moose1", "lego.cattle.io/fields1")

			txC.EXPECT().Query(gomock.Any(), WSIgnoringMatcher(rawStmt3))
			c.EXPECT().ReadStringsN(gomock.Any(), 2).Return([][]string{{"field.cattle.io/fixer", "moose1"}}, nil)
			// Override check:
			rawStmt2 = `SELECT f."spec.projectName" FROM  "_v1_Pods_fields" f WHERE f.key = ?`
			txC.EXPECT().Query(gomock.Any(), WSIgnoringMatcher(rawStmt2), "field.cattle.io/fixer")
			c.EXPECT().ReadStrings(gomock.Any())

			rawStmt4 := `UPDATE "_v1_Pods_fields" SET "spec.projectName" = ? WHERE key = ?`
			txC.EXPECT().Exec(rawStmt4, "moose1", "field.cattle.io/fixer")
			// And again for the other object
		}

		err := store.Add(testObject)
		assert.Nil(t, err)
	},
	})

	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) {
			test.test(t)
		})
	}
}

func SetupMockDB(t *testing.T) (*MockClient, *MockTxClient) {
	ctrl := gomock.NewController(t)
	dbC := NewMockClient(ctrl) // add functionality once store expectation are known
	txC := NewMockTxClient(ctrl)
	stmt := NewMockStmt(ctrl)
	txC.EXPECT().Exec(fmt.Sprintf(dropBaseStmtFmt, "testStoreObject")).Return(nil, nil)
	txC.EXPECT().Exec(fmt.Sprintf(createTableFmt, "testStoreObject")).Return(nil, nil)
	dbC.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
		func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
			err := f(txC)
			if err != nil {
				t.Fail()
			}
		})

	// use stmt mock here
	dbC.EXPECT().Prepare(fmt.Sprintf(upsertStmtFmt, "testStoreObject")).Return(stmt, nil)
	dbC.EXPECT().Prepare(fmt.Sprintf(deleteStmtFmt, "testStoreObject")).Return(stmt, nil)
	dbC.EXPECT().Prepare(fmt.Sprintf(deleteAllStmtFmt, "testStoreObject")).Return(stmt, nil)
	dbC.EXPECT().Prepare(fmt.Sprintf(dropBaseStmtFmt, "testStoreObject")).Return(stmt, nil)
	dbC.EXPECT().Prepare(fmt.Sprintf(getStmtFmt, "testStoreObject")).Return(stmt, nil)
	dbC.EXPECT().Prepare(fmt.Sprintf(listStmtFmt, "testStoreObject")).Return(stmt, nil)
	dbC.EXPECT().Prepare(fmt.Sprintf(listKeysStmtFmt, "testStoreObject")).Return(stmt, nil)

	return dbC, txC
}

func SetupStore(t *testing.T, client *MockClient, shouldEncrypt bool) *Store {
	name := "testStoreObject"
	gvk := schema.GroupVersionKind{Group: "", Version: "v1", Kind: name}
	store, err := NewStore(context.Background(), testStoreObject{}, testStoreKeyFunc, client, shouldEncrypt, gvk, name, nil, nil)
	if err != nil {
		t.Error(err)
	}
	return store
}

func gvkKey(group, version, kind string) string {
	return group + "_" + version + "_" + kind
}

func SetupStoreWithExternalDependencies(t *testing.T, client *MockClient, updateExternal bool, updateSelf bool) *Store {
	name := "testStoreObject"
	gvk := schema.GroupVersionKind{Group: "", Version: "v1", Kind: name}
	namespaceProjectLabelDep := sqltypes.MustNewExternalLabelDependency(sqltypes.ExternalLabelDependency{
		SourceGVK: gvkKey("", "v1", "Namespace"),
		TargetGVK: gvkKey("management.cattle.io", "v3", "Project"),
		SourceLabelTargetField: map[string]string{
			"field.cattle.io/projectId": "metadata.name",
		},
		TargetFinalFieldName: "spec.displayName",
	})
	namespaceNonLabelDep := sqltypes.ExternalDependency{
		SourceGVK:            gvkKey("", "v1", "Pods"),
		SourceFieldName:      "field.cattle.io/fixer",
		TargetGVK:            gvkKey("provisioner.cattle.io", "v3", "Cluster"),
		TargetKeyFieldName:   "metadata.name",
		TargetFinalFieldName: "spec.projectName",
	}
	updateInfo := sqltypes.ExternalGVKUpdates{
		AffectedGVK:               schema.GroupVersionKind{Group: "", Version: "v1", Kind: "Pod"},
		ExternalDependencies:      []sqltypes.ExternalDependency{namespaceNonLabelDep},
		ExternalLabelDependencies: []sqltypes.ExternalLabelDependency{namespaceProjectLabelDep},
	}
	externalUpdateInfo := &updateInfo
	selfUpdateInfo := &updateInfo
	if !updateExternal {
		externalUpdateInfo = nil
	}
	if !updateSelf {
		selfUpdateInfo = nil
	}
	store, err := NewStore(context.Background(), testStoreObject{}, testStoreKeyFunc, client, false, gvk, name, externalUpdateInfo, selfUpdateInfo)
	if err != nil {
		t.Error(err)
	}
	return store
}

/**
SELECT DISTINCT f.key, ex2."spec.displayName" FROM "_v1_Namespace_fields" f
	LEFT OUTER JOIN "_v1_Namespace_labels" lt0 ON f.key = lt0.key
	JOIN "management.cattle.io_v3_Project_fields" ex2 ON (lt0.value = ex2."metadata.name")
	WHERE (lt0.label = "field.cattle.io/projectId") AND f."spec.displayName" != ex2."spec.displayName"
*/

// TestUpdateExternalInfoUsesTransactionConnection pins the invariant that
// updateExternalInfo issues no pooled statement while the write transaction is
// open.
//
// A *sql.Stmt prepared on the pool records every connection it was prepared on,
// and Stmt.finalClose takes driverConn.Lock on each of them - but rows.Close
// hands that connection back to the pool before running finalClose. A writer
// that grabs the freed connection holds its mutex for the whole of
// BEGIN IMMEDIATE, so the transaction holding the SQLite write lock ends up
// waiting on a writer waiting for that same write lock. Only busy_timeout
// breaks the cycle; production saw 335s and 344s holds.
//
// The mocks are strict, so any call to Client.Prepare or Client.QueryForRows
// between BEGIN and COMMIT fails the test. Every read must go through
// TxClient.Query, which reuses the transaction's own connection and never
// creates a *sql.Stmt.
func TestUpdateExternalInfoUsesTransactionConnection(t *testing.T) {
	c, txC := SetupMockDB(t)
	store := SetupStoreWithExternalDependencies(t, c, true, false)

	testObject := testStoreObject{Id: "testStoreObject", Val: "a"}
	testObjectSerialized := db.SerializedObject{Bytes: []byte("testobject")}

	c.EXPECT().Serialize(testObject, false).Return(testObjectSerialized, nil)
	c.EXPECT().Upsert(txC, store.upsertStmt, "testStoreObject", testObjectSerialized).Return(nil)
	c.EXPECT().WithTransaction(gomock.Any(), true, gomock.Any()).Return(nil).Do(
		func(ctx context.Context, shouldEncrypt bool, f db.WithTransactionFunction) {
			assert.Nil(t, f(txC))
		}).Times(2)

	// The helper wires one label dependency and one non-label dependency, so
	// each of these happens twice: the dependency query, then the
	// overrideCheck read, both on the transaction.
	txC.EXPECT().Query(gomock.Any(), gomock.Any()).Return(nil, nil).Times(2)
	c.EXPECT().ReadStringsN(gomock.Any(), 2).
		Return([][]string{{"some/key", "newvalue"}}, nil).Times(2)
	txC.EXPECT().Query(gomock.Any(), gomock.Any(), "some/key").Return(nil, nil).Times(2)
	c.EXPECT().ReadStrings(gomock.Any()).Return(nil, nil).Times(2)

	// The UPDATEs are one-shots on the tx, not a pooled Prepare + tx.Stmt.
	txC.EXPECT().Exec(
		`UPDATE "_v1_Namespace_fields" SET "spec.displayName" = ? WHERE key = ?`,
		"newvalue", "some/key").Return(nil, nil)
	txC.EXPECT().Exec(
		`UPDATE "_v1_Pods_fields" SET "spec.projectName" = ? WHERE key = ?`,
		"newvalue", "some/key").Return(nil, nil)

	assert.Nil(t, store.Add(testObject))
}
