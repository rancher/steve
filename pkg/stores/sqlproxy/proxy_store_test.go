package sqlproxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/rancher/apiserver/pkg/apierror"
	"github.com/rancher/apiserver/pkg/types"
	"github.com/rancher/steve/pkg/accesscontrol"
	"github.com/rancher/steve/pkg/attributes"
	"github.com/rancher/steve/pkg/client"
	"github.com/rancher/steve/pkg/resources/common"
	"github.com/rancher/steve/pkg/resources/ownership"
	"github.com/rancher/steve/pkg/sqlcache/informer"
	"github.com/rancher/steve/pkg/sqlcache/informer/factory"
	"github.com/rancher/steve/pkg/sqlcache/partition"
	"github.com/rancher/steve/pkg/sqlcache/sqltypes"
	"github.com/rancher/steve/pkg/stores/sqlpartition/listprocessor"
	"github.com/rancher/steve/pkg/stores/sqlproxy/tablelistconvert"
	"github.com/rancher/wrangler/v3/pkg/schemas"
	"github.com/rancher/wrangler/v3/pkg/schemas/validation"
	"github.com/stretchr/testify/assert"

	"go.uber.org/mock/gomock"

	//"github.com/pkg/errors"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	schema2 "k8s.io/apimachinery/pkg/runtime/schema"
	apitypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/authentication/user"
	krequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
	clientgotesting "k8s.io/client-go/testing"
)

//go:generate go tool -modfile ../../../gotools/mockgen/go.mod mockgen --build_flags=--mod=mod -package sqlproxy -destination ./proxy_mocks_test.go github.com/rancher/steve/pkg/stores/sqlproxy Cache,CacheFactory,SchemaColumnSetter,RelationshipNotifier,TransformBuilder,SchemaCollection
//go:generate go tool -modfile ../../../gotools/mockgen/go.mod mockgen --build_flags=--mod=mod -package sqlproxy -destination ./client_mocks_test.go github.com/rancher/steve/pkg/client ClientGetter
//go:generate go tool -modfile ../../../gotools/mockgen/go.mod mockgen --build_flags=--mod=mod -package sqlproxy -destination ./sql_informer_mocks_test.go github.com/rancher/steve/pkg/sqlcache/informer ByOptionsLister
//go:generate go tool -modfile ../../../gotools/mockgen/go.mod mockgen --build_flags=--mod=mod -package sqlproxy -destination ./dynamic_mocks_test.go k8s.io/client-go/dynamic ResourceInterface

var c *watch.FakeWatcher

type testFactory struct {
	*client.Factory

	fakeClient *fake.FakeDynamicClient
}

func (t *testFactory) TableClient(ctx *types.APIRequest, schema *types.APISchema, namespace string, warningHandler rest.WarningHandler) (dynamic.ResourceInterface, error) {
	return t.fakeClient.Resource(schema2.GroupVersionResource{}).Namespace(namespace), nil
}

func (t *testFactory) Client(ctx *types.APIRequest, schema *types.APISchema, namespace string, warningHandler rest.WarningHandler) (dynamic.ResourceInterface, error) {
	return t.fakeClient.Resource(schema2.GroupVersionResource{}).Namespace(namespace), nil
}

func TestNewProxyStore(t *testing.T) {
	type testCase struct {
		description string
		test        func(t *testing.T)
	}
	var tests []testCase
	tests = append(tests, testCase{
		description: "NewProxyStore() with no errors returned should return no errors. Should initialize and assign" +
			" a namespace cache.",
		test: func(t *testing.T) {
			scc := NewMockSchemaColumnSetter(gomock.NewController(t))
			cg := NewMockClientGetter(gomock.NewController(t))
			rn := NewMockRelationshipNotifier(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))
			ri := NewMockResourceInterface(gomock.NewController(t))
			bloi := NewMockByOptionsLister(gomock.NewController(t))
			c := &factory.Cache{
				ByOptionsLister: &informer.Informer{
					ByOptionsLister: bloi,
				},
			}

			nsSchema := &types.APISchema{
				Schema: &schemas.Schema{
					Attributes: map[string]interface{}{
						"group":    "",
						"version":  "v1",
						"kind":     "Namespace",
						"resource": "namespaces",
					},
				},
			}
			sc := NewMockSchemaCollection(gomock.NewController(t))
			sc.EXPECT().ByGVK(attributes.GVK(nsSchema)).Return("namespace")
			sc.EXPECT().Schema("namespace").Return(nsSchema)

			scc.EXPECT().SetColumns(context.Background(), nsSchema).Return(nil)
			cg.EXPECT().TableAdminClient(nil, nsSchema, "", &WarningBuffer{}).Return(ri, nil)
			idField := &informer.JSONPathField{Path: []string{"id"}}
			stateField := &informer.JSONPathField{Path: []string{"metadata", "state", "name"}}
			descriptionField := &informer.JSONPathField{Path: []string{"metadata", "annotations", "field.cattle.io/description"}}
			displayField := &informer.JSONPathField{Path: []string{"spec", "displayName"}}
			cf.EXPECT().CacheFor(context.Background(),
				map[string]informer.IndexedField{
					idField.ColumnName():          idField,
					stateField.ColumnName():       stateField,
					descriptionField.ColumnName(): descriptionField,
					displayField.ColumnName():     displayField,
				},
				gomock.Any(),
				gomock.Any(),
				gomock.Any(),
				&tablelistconvert.Client{ResourceInterface: ri},
				attributes.GVK(nsSchema),
				false,
				true, gomock.Any()).Return(c, nil)
			s, err := NewProxyStore(context.Background(), scc, cg, rn, nil, sc, cf, true)
			assert.Nil(t, err)
			assert.Equal(t, scc, s.columnSetter)
			assert.Equal(t, cg, s.clientGetter)
			assert.Equal(t, rn, s.notifier)
			assert.Equal(t, s.cacheFactory, cf)
			assert.NotNil(t, s.namespaceCache)
		},
	})
	tests = append(tests, testCase{
		description: "NewProxyStore() with no errors returned and no namespace cache should return no errors but should not initialize and assign" +
			" a namespace cache.",
		test: func(t *testing.T) {
			scc := NewMockSchemaColumnSetter(gomock.NewController(t))
			cg := NewMockClientGetter(gomock.NewController(t))
			rn := NewMockRelationshipNotifier(gomock.NewController(t))
			sc := NewMockSchemaCollection(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))
			s, err := NewProxyStore(context.Background(), scc, cg, rn, nil, sc, cf, false)
			assert.Nil(t, err)
			assert.Equal(t, scc, s.columnSetter)
			assert.Equal(t, cg, s.clientGetter)
			assert.Equal(t, rn, s.notifier)
			assert.Equal(t, s.cacheFactory, cf)
			assert.Nil(t, s.namespaceCache)
		},
	})
	tests = append(tests, testCase{
		description: "NewProxyStore() with schema column setter SetColumns() error returned should return an error" +
			" and not set namespace cache.",
		test: func(t *testing.T) {
			scc := NewMockSchemaColumnSetter(gomock.NewController(t))
			cg := NewMockClientGetter(gomock.NewController(t))
			rn := NewMockRelationshipNotifier(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))

			nsSchema := &types.APISchema{
				Schema: &schemas.Schema{
					Attributes: map[string]interface{}{
						"group":    "",
						"version":  "v1",
						"kind":     "Namespace",
						"resource": "namespaces",
					},
				},
			}
			sc := NewMockSchemaCollection(gomock.NewController(t))
			sc.EXPECT().ByGVK(attributes.GVK(nsSchema)).Return("namespace")
			sc.EXPECT().Schema("namespace").Return(nsSchema)

			scc.EXPECT().SetColumns(context.Background(), nsSchema).Return(fmt.Errorf("error"))

			s, err := NewProxyStore(context.Background(), scc, cg, rn, nil, sc, cf, true)
			assert.Nil(t, err)
			assert.Equal(t, scc, s.columnSetter)
			assert.Equal(t, cg, s.clientGetter)
			assert.Equal(t, rn, s.notifier)
			assert.Equal(t, s.cacheFactory, cf)
			assert.Nil(t, s.namespaceCache)
		},
	})
	tests = append(tests, testCase{
		description: "NewProxyStore() with client getter TableAdminClient() error should return error" +
			" and not set namespace cache.",
		test: func(t *testing.T) {
			scc := NewMockSchemaColumnSetter(gomock.NewController(t))
			cg := NewMockClientGetter(gomock.NewController(t))
			rn := NewMockRelationshipNotifier(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))

			nsSchema := &types.APISchema{
				Schema: &schemas.Schema{
					Attributes: map[string]interface{}{
						"group":    "",
						"version":  "v1",
						"kind":     "Namespace",
						"resource": "namespaces",
					},
				},
			}
			sc := NewMockSchemaCollection(gomock.NewController(t))
			sc.EXPECT().ByGVK(attributes.GVK(nsSchema)).Return("namespace")
			sc.EXPECT().Schema("namespace").Return(nsSchema)

			scc.EXPECT().SetColumns(context.Background(), nsSchema).Return(nil)
			cg.EXPECT().TableAdminClient(nil, nsSchema, "", &WarningBuffer{}).Return(nil, fmt.Errorf("error"))

			s, err := NewProxyStore(context.Background(), scc, cg, rn, nil, sc, cf, true)
			assert.Nil(t, err)
			assert.Equal(t, scc, s.columnSetter)
			assert.Equal(t, cg, s.clientGetter)
			assert.Equal(t, rn, s.notifier)
			assert.Equal(t, s.cacheFactory, cf)
			assert.Nil(t, s.namespaceCache)
		},
	})
	tests = append(tests, testCase{
		description: "NewProxyStore() with client getter TableAdminClient() error returned should return not return and error" +
			" and not set namespace cache.",
		test: func(t *testing.T) {
			scc := NewMockSchemaColumnSetter(gomock.NewController(t))
			cg := NewMockClientGetter(gomock.NewController(t))
			rn := NewMockRelationshipNotifier(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))
			ri := NewMockResourceInterface(gomock.NewController(t))

			nsSchema := &types.APISchema{
				Schema: &schemas.Schema{
					Attributes: map[string]interface{}{
						"group":    "",
						"version":  "v1",
						"kind":     "Namespace",
						"resource": "namespaces",
					},
				},
			}
			sc := NewMockSchemaCollection(gomock.NewController(t))
			sc.EXPECT().ByGVK(attributes.GVK(nsSchema)).Return("namespace")
			sc.EXPECT().Schema("namespace").Return(nsSchema)

			scc.EXPECT().SetColumns(context.Background(), nsSchema).Return(nil)
			cg.EXPECT().TableAdminClient(nil, nsSchema, "", &WarningBuffer{}).Return(ri, nil)
			idField := &informer.JSONPathField{Path: []string{"id"}}
			stateField := &informer.JSONPathField{Path: []string{"metadata", "state", "name"}}
			descriptionField := &informer.JSONPathField{Path: []string{"metadata", "annotations", "field.cattle.io/description"}}
			displayField := &informer.JSONPathField{Path: []string{"spec", "displayName"}}
			cf.EXPECT().CacheFor(context.Background(),
				map[string]informer.IndexedField{
					idField.ColumnName():          idField,
					stateField.ColumnName():       stateField,
					descriptionField.ColumnName(): descriptionField,
					displayField.ColumnName():     displayField,
				},
				gomock.Any(),
				gomock.Any(),
				gomock.Any(),
				&tablelistconvert.Client{ResourceInterface: ri},
				attributes.GVK(nsSchema),
				false,
				true, gomock.Any()).Return(nil, fmt.Errorf("error"))

			s, err := NewProxyStore(context.Background(), scc, cg, rn, nil, sc, cf, true)
			assert.Nil(t, err)
			assert.Equal(t, scc, s.columnSetter)
			assert.Equal(t, cg, s.clientGetter)
			assert.Equal(t, rn, s.notifier)
			assert.Equal(t, s.cacheFactory, cf)
			assert.Nil(t, s.namespaceCache)
		},
	})
	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) { test.test(t) })
	}
}

type testContextKey struct{}

func setupContext(req *types.APIRequest) {
	*req = *req.WithContext(context.WithValue(req.Context(), testContextKey{}, new(testContextKey)))
}

func isDerivedContext(ctx context.Context) bool {
	return ctx.Value(testContextKey{}) != nil
}

func TestListByPartitions(t *testing.T) {
	type testCase struct {
		description string
		test        func(t *testing.T)
	}
	var tests []testCase
	tests = append(tests, testCase{
		description: "client ListByPartitions() with no errors returned should return no errors. Should pass fields from schema.",
		test: func(t *testing.T) {
			cg := NewMockClientGetter(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))
			ri := NewMockResourceInterface(gomock.NewController(t))
			bloi := NewMockByOptionsLister(gomock.NewController(t))
			tb := NewMockTransformBuilder(gomock.NewController(t))
			inf := &informer.Informer{
				ByOptionsLister: bloi,
			}
			c := &factory.Cache{
				ByOptionsLister: inf,
			}
			s := &Store{
				ctx:              context.Background(),
				namespaceCache:   &factory.Cache{ByOptionsLister: bloi},
				clientGetter:     cg,
				cacheFactory:     cf,
				transformBuilder: tb,
			}
			var partitions []partition.Partition
			req := &types.APIRequest{
				Request: &http.Request{
					URL: &url.URL{},
				},
			}
			schema := &types.APISchema{
				Schema: &schemas.Schema{Attributes: map[string]interface{}{
					"columns": []common.ColumnDefinition{
						{
							Field: "some.field",
						},
					},
					"verbs": []string{"list", "watch"},
				}},
			}
			expectedItems := []unstructured.Unstructured{
				{
					Object: map[string]interface{}{
						"kind": "apple",
						"metadata": map[string]interface{}{
							"name": "fuji",
						},
						"data": map[string]interface{}{
							"color": "pink",
						},
					},
				},
			}
			listToReturn := &unstructured.UnstructuredList{
				Items: make([]unstructured.Unstructured, len(expectedItems), len(expectedItems)),
			}
			gvk := schema2.GroupVersionKind{
				Group:   "some",
				Version: "test",
				Kind:    "gvk",
			}
			gvkField := &informer.JSONPathField{Path: []string{"gvk", "specific", "fields"}}
			TypeSpecificIndexedFields["some_test_gvk"] = map[string]informer.IndexedField{gvkField.ColumnName(): gvkField}

			setupContext(req)
			attributes.SetGVK(schema, gvk)
			// ListByPartitions copies point so we need some original record of items to ensure as asserting listToReturn's
			// items is equal to the list returned by ListByParititons doesn't ensure no mutation happened
			copy(listToReturn.Items, expectedItems)
			opts, err := listprocessor.ParseQuery(req, "")
			assert.Nil(t, err)
			cg.EXPECT().TableAdminClient(req, schema, "", &WarningBuffer{}).Return(ri, nil)
			// This tests that fields are being extracted from schema columns and the type specific fields map
			someField := &informer.JSONPathField{Path: []string{"some", "field"}}
			idField := &informer.JSONPathField{Path: []string{"id"}}
			stateField := &informer.JSONPathField{Path: []string{"metadata", "state", "name"}}
			descriptionField := &informer.JSONPathField{Path: []string{"metadata", "annotations", "field.cattle.io/description"}}
			cf.EXPECT().CacheFor(gomock.Cond(isDerivedContext),
				map[string]informer.IndexedField{
					someField.ColumnName():        someField,
					idField.ColumnName():          idField,
					stateField.ColumnName():       stateField,
					descriptionField.ColumnName(): descriptionField,
					gvkField.ColumnName():         gvkField,
				},
				gomock.Any(),
				gomock.Any(),
				gomock.Any(),
				&tablelistconvert.Client{ResourceInterface: ri},
				attributes.GVK(schema),
				attributes.Namespaced(schema),
				true, gomock.Any()).Return(c, nil)
			cf.EXPECT().DoneWithCache(c)
			tb.EXPECT().GetTransformFunc(attributes.GVK(schema), []common.ColumnDefinition{{Field: "some.field"}}, false, nil).Return(func(obj interface{}) (interface{}, error) { return obj, nil })
			bloi.EXPECT().ListByOptions(gomock.Cond(isDerivedContext), &opts, partitions, req.Namespace).Return(listToReturn, len(listToReturn.Items), nil, "", nil)
			list, total, summary, contToken, err := s.ListByPartitions(req, schema, partitions)
			assert.Nil(t, err)
			assert.Equal(t, expectedItems, list.Items)
			assert.Equal(t, len(expectedItems), total)
			assert.Nil(t, summary)
			assert.Equal(t, "", contToken)
		},
	})
	tests = append(tests, testCase{
		description: "client ListByPartitions() with no errors returned should return no errors. Should pass fields" +
			" from schema.",
		test: func(t *testing.T) {
			nsi := &factory.Cache{
				ByOptionsLister: NewMockByOptionsLister(gomock.NewController(t)),
			}
			cg := NewMockClientGetter(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))
			tb := NewMockTransformBuilder(gomock.NewController(t))

			s := &Store{
				ctx:              context.Background(),
				namespaceCache:   nsi,
				clientGetter:     cg,
				cacheFactory:     cf,
				transformBuilder: tb,
			}
			var partitions []partition.Partition
			req := &types.APIRequest{
				Request: &http.Request{
					URL: &url.URL{},
				},
			}
			schema := &types.APISchema{
				Schema: &schemas.Schema{Attributes: map[string]interface{}{
					"columns": []common.ColumnDefinition{
						{
							Field: "some.field",
						},
					},
					"verbs": []string{"list", "watch"},
				}},
			}
			expectedItems := []unstructured.Unstructured{
				{
					Object: map[string]interface{}{
						"kind": "apple",
						"metadata": map[string]interface{}{
							"name": "fuji",
						},
						"data": map[string]interface{}{
							"color": "pink",
						},
					},
				},
			}
			listToReturn := &unstructured.UnstructuredList{
				Items: make([]unstructured.Unstructured, len(expectedItems), len(expectedItems)),
			}
			gvk := schema2.GroupVersionKind{
				Group:   "some",
				Version: "test",
				Kind:    "gvk",
			}
			gvkField := &informer.JSONPathField{Path: []string{"gvk", "specific", "fields"}}
			TypeSpecificIndexedFields["some_test_gvk"] = map[string]informer.IndexedField{gvkField.ColumnName(): gvkField}

			setupContext(req)
			attributes.SetGVK(schema, gvk)
			// ListByPartitions copies point so we need some original record of items to ensure as asserting listToReturn's
			// items is equal to the list returned by ListByPartitions doesn't ensure no mutation happened
			copy(listToReturn.Items, expectedItems)
			_, err := listprocessor.ParseQuery(req, "")
			assert.Nil(t, err)
			cg.EXPECT().TableAdminClient(req, schema, "", &WarningBuffer{}).Return(nil, fmt.Errorf("error"))

			_, _, _, _, err = s.ListByPartitions(req, schema, partitions)
			assert.NotNil(t, err)
		},
	})
	tests = append(tests, testCase{
		description: "client ListByPartitions() should detect listable-but-unwatchable schema, still work normally",
		test: func(t *testing.T) {
			cg := NewMockClientGetter(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))
			ri := NewMockResourceInterface(gomock.NewController(t))
			bloi := NewMockByOptionsLister(gomock.NewController(t))
			nsi := factory.Cache{
				ByOptionsLister: bloi,
			}
			tb := NewMockTransformBuilder(gomock.NewController(t))
			inf := &informer.Informer{
				ByOptionsLister: bloi,
			}
			c := &factory.Cache{
				ByOptionsLister: inf,
			}
			s := &Store{
				ctx:              context.Background(),
				namespaceCache:   &nsi,
				clientGetter:     cg,
				cacheFactory:     cf,
				transformBuilder: tb,
			}
			var partitions []partition.Partition
			req := &types.APIRequest{
				Request: &http.Request{
					URL: &url.URL{},
				},
			}
			setupContext(req)
			schema := &types.APISchema{
				Schema: &schemas.Schema{Attributes: map[string]interface{}{
					"columns": []common.ColumnDefinition{
						{
							Field: "some.field",
						},
					},
					// note: no watch here
					"verbs": []string{"list"},
				}},
			}
			expectedItems := []unstructured.Unstructured{
				{
					Object: map[string]interface{}{
						"kind": "apple",
						"metadata": map[string]interface{}{
							"name": "fuji",
						},
						"data": map[string]interface{}{
							"color": "pink",
						},
					},
				},
			}
			listToReturn := &unstructured.UnstructuredList{
				Items: make([]unstructured.Unstructured, len(expectedItems), len(expectedItems)),
			}
			gvk := schema2.GroupVersionKind{
				Group:   "some",
				Version: "test",
				Kind:    "gvk",
			}
			gvkField := &informer.JSONPathField{Path: []string{"gvk", "specific", "fields"}}
			TypeSpecificIndexedFields["some_test_gvk"] = map[string]informer.IndexedField{gvkField.ColumnName(): gvkField}

			attributes.SetGVK(schema, gvk)
			// ListByPartitions copies point so we need some original record of items to ensure as asserting listToReturn's
			// items is equal to the list returned by ListByParititons doesn't ensure no mutation happened
			copy(listToReturn.Items, expectedItems)
			opts, err := listprocessor.ParseQuery(req, "")
			assert.Nil(t, err)
			cg.EXPECT().TableAdminClient(req, schema, "", &WarningBuffer{}).Return(ri, nil)

			// This tests that fields are being extracted from schema columns and the type specific fields map
			// note also the watchable bool is expected to be false
			someField := &informer.JSONPathField{Path: []string{"some", "field"}}
			idField := &informer.JSONPathField{Path: []string{"id"}}
			stateField := &informer.JSONPathField{Path: []string{"metadata", "state", "name"}}
			descriptionField := &informer.JSONPathField{Path: []string{"metadata", "annotations", "field.cattle.io/description"}}
			cf.EXPECT().CacheFor(gomock.Cond(isDerivedContext),
				map[string]informer.IndexedField{
					someField.ColumnName():        someField,
					idField.ColumnName():          idField,
					stateField.ColumnName():       stateField,
					descriptionField.ColumnName(): descriptionField,
					gvkField.ColumnName():         gvkField,
				},
				gomock.Any(),
				gomock.Any(),
				gomock.Any(),
				&tablelistconvert.Client{ResourceInterface: ri},
				attributes.GVK(schema),
				attributes.Namespaced(schema),
				false, gomock.Any()).Return(c, nil)
			cf.EXPECT().DoneWithCache(c)

			tb.EXPECT().GetTransformFunc(attributes.GVK(schema), []common.ColumnDefinition{{Field: "some.field"}}, false, nil).Return(func(obj interface{}) (interface{}, error) { return obj, nil })
			bloi.EXPECT().ListByOptions(gomock.Cond(isDerivedContext), &opts, partitions, req.Namespace).Return(listToReturn, len(listToReturn.Items), nil, "", nil)
			list, total, summary, contToken, err := s.ListByPartitions(req, schema, partitions)
			assert.Nil(t, err)
			assert.Equal(t, expectedItems, list.Items)
			assert.Equal(t, len(expectedItems), total)
			assert.Equal(t, "", contToken)
			assert.Nil(t, summary)
		},
	})
	tests = append(tests, testCase{
		description: "client ListByPartitions() with CacheFor() error returned should return an errors. Should pass fields",
		test: func(t *testing.T) {
			nsi := factory.Cache{
				ByOptionsLister: NewMockByOptionsLister(gomock.NewController(t)),
			}
			cg := NewMockClientGetter(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))
			ri := NewMockResourceInterface(gomock.NewController(t))
			tb := NewMockTransformBuilder(gomock.NewController(t))

			s := &Store{
				ctx:              context.Background(),
				namespaceCache:   &nsi,
				clientGetter:     cg,
				cacheFactory:     cf,
				transformBuilder: tb,
			}
			var partitions []partition.Partition
			req := &types.APIRequest{
				Request: &http.Request{
					URL: &url.URL{},
				},
			}
			schema := &types.APISchema{
				Schema: &schemas.Schema{Attributes: map[string]interface{}{
					"columns": []common.ColumnDefinition{
						{
							Field: "some.field",
						},
					},
					"verbs": []string{"list", "watch"},
				}},
			}
			expectedItems := []unstructured.Unstructured{
				{
					Object: map[string]interface{}{
						"kind": "apple",
						"metadata": map[string]interface{}{
							"name": "fuji",
						},
						"data": map[string]interface{}{
							"color": "pink",
						},
					},
				},
			}
			listToReturn := &unstructured.UnstructuredList{
				Items: make([]unstructured.Unstructured, len(expectedItems), len(expectedItems)),
			}
			gvk := schema2.GroupVersionKind{
				Group:   "some",
				Version: "test",
				Kind:    "gvk",
			}
			gvkField := &informer.JSONPathField{Path: []string{"gvk", "specific", "fields"}}
			TypeSpecificIndexedFields["some_test_gvk"] = map[string]informer.IndexedField{gvkField.ColumnName(): gvkField}

			setupContext(req)
			attributes.SetGVK(schema, gvk)
			// ListByPartitions copies point so we need some original record of items to ensure as asserting listToReturn's
			// items is equal to the list returned by ListByParititons doesn't ensure no mutation happened
			copy(listToReturn.Items, expectedItems)
			_, err := listprocessor.ParseQuery(req, "")
			assert.Nil(t, err)
			cg.EXPECT().TableAdminClient(req, schema, "", &WarningBuffer{}).Return(ri, nil)
			// This tests that fields are being extracted from schema columns and the type specific fields map
			tb.EXPECT().GetTransformFunc(attributes.GVK(schema), gomock.Any(), false, nil).Return(func(obj interface{}) (interface{}, error) { return obj, nil })
			someField := &informer.JSONPathField{Path: []string{"some", "field"}}
			idField := &informer.JSONPathField{Path: []string{"id"}}
			stateField := &informer.JSONPathField{Path: []string{"metadata", "state", "name"}}
			descriptionField := &informer.JSONPathField{Path: []string{"metadata", "annotations", "field.cattle.io/description"}}
			cf.EXPECT().CacheFor(gomock.Cond(isDerivedContext),
				map[string]informer.IndexedField{
					someField.ColumnName():        someField,
					idField.ColumnName():          idField,
					stateField.ColumnName():       stateField,
					descriptionField.ColumnName(): descriptionField,
					gvkField.ColumnName():         gvkField,
				},
				gomock.Any(),
				gomock.Any(),
				gomock.Any(),
				&tablelistconvert.Client{ResourceInterface: ri},
				attributes.GVK(schema),
				attributes.Namespaced(schema),
				true, gomock.Any()).Return(nil, fmt.Errorf("error"))

			_, _, _, _, err = s.ListByPartitions(req, schema, partitions)
			assert.NotNil(t, err)
		},
	})
	tests = append(tests, testCase{
		description: "client ListByPartitions() with ListByOptions() error returned should return an errors. Should pass fields from schema.",
		test: func(t *testing.T) {
			nsi := factory.Cache{
				ByOptionsLister: NewMockByOptionsLister(gomock.NewController(t)),
			}
			cg := NewMockClientGetter(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))
			ri := NewMockResourceInterface(gomock.NewController(t))
			bloi := NewMockByOptionsLister(gomock.NewController(t))
			tb := NewMockTransformBuilder(gomock.NewController(t))
			inf := &informer.Informer{
				ByOptionsLister: bloi,
			}
			c := &factory.Cache{
				ByOptionsLister: inf,
			}
			s := &Store{
				ctx:              context.Background(),
				namespaceCache:   &nsi,
				clientGetter:     cg,
				cacheFactory:     cf,
				transformBuilder: tb,
			}
			var partitions []partition.Partition
			req := &types.APIRequest{
				Request: &http.Request{
					URL: &url.URL{},
				},
			}
			schema := &types.APISchema{
				Schema: &schemas.Schema{Attributes: map[string]interface{}{
					"columns": []common.ColumnDefinition{
						{
							Field: "some.field",
						},
					},
					"verbs": []string{"list", "watch"},
				}},
			}
			expectedItems := []unstructured.Unstructured{
				{
					Object: map[string]interface{}{
						"kind": "apple",
						"metadata": map[string]interface{}{
							"name": "fuji",
						},
						"data": map[string]interface{}{
							"color": "pink",
						},
					},
				},
			}
			listToReturn := &unstructured.UnstructuredList{
				Items: make([]unstructured.Unstructured, len(expectedItems), len(expectedItems)),
			}
			gvk := schema2.GroupVersionKind{
				Group:   "some",
				Version: "test",
				Kind:    "gvk",
			}
			gvkField := &informer.JSONPathField{Path: []string{"gvk", "specific", "fields"}}
			TypeSpecificIndexedFields["some_test_gvk"] = map[string]informer.IndexedField{gvkField.ColumnName(): gvkField}

			setupContext(req)
			attributes.SetGVK(schema, gvk)
			// ListByPartitions copies point so we need some original record of items to ensure as asserting listToReturn's
			// items is equal to the list returned by ListByParititons doesn't ensure no mutation happened
			copy(listToReturn.Items, expectedItems)
			opts, err := listprocessor.ParseQuery(req, "")
			assert.Nil(t, err)
			cg.EXPECT().TableAdminClient(req, schema, "", &WarningBuffer{}).Return(ri, nil)
			// This tests that fields are being extracted from schema columns and the type specific fields map
			someField := &informer.JSONPathField{Path: []string{"some", "field"}}
			idField := &informer.JSONPathField{Path: []string{"id"}}
			stateField := &informer.JSONPathField{Path: []string{"metadata", "state", "name"}}
			descriptionField := &informer.JSONPathField{Path: []string{"metadata", "annotations", "field.cattle.io/description"}}
			cf.EXPECT().CacheFor(gomock.Cond(isDerivedContext),
				map[string]informer.IndexedField{
					someField.ColumnName():        someField,
					idField.ColumnName():          idField,
					stateField.ColumnName():       stateField,
					descriptionField.ColumnName(): descriptionField,
					gvkField.ColumnName():         gvkField,
				},
				gomock.Any(),
				gomock.Any(),
				gomock.Any(),
				&tablelistconvert.Client{ResourceInterface: ri},
				attributes.GVK(schema),
				attributes.Namespaced(schema),
				true, gomock.Any()).Return(c, nil)
			cf.EXPECT().DoneWithCache(c)
			bloi.EXPECT().ListByOptions(gomock.Cond(isDerivedContext), &opts, partitions, req.Namespace).Return(nil, 0, nil, "", fmt.Errorf("error"))
			tb.EXPECT().GetTransformFunc(attributes.GVK(schema), gomock.Any(), false, nil).Return(func(obj interface{}) (interface{}, error) { return obj, nil })

			_, _, _, _, err = s.ListByPartitions(req, schema, partitions)
			assert.NotNil(t, err)
		},
	})
	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) {
			test.test(t)
		})
	}
}

func TestAugmentRelationships(t *testing.T) {
	type testCase struct {
		description string
		test        func(t *testing.T)
	}
	var tests []testCase
	tests = append(tests, testCase{
		description: "unrecognized GVKs aren't augmented",
		test: func(t *testing.T) {
			nsi := &factory.Cache{
				ByOptionsLister: NewMockByOptionsLister(gomock.NewController(t)),
			}
			cg := NewMockClientGetter(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))
			tb := NewMockTransformBuilder(gomock.NewController(t))
			s := &Store{
				ctx:              context.Background(),
				namespaceCache:   nsi,
				clientGetter:     cg,
				cacheFactory:     cf,
				transformBuilder: tb,
			}
			req := &types.APIRequest{
				Request: &http.Request{
					URL: &url.URL{},
				},
			}
			schema := &types.APISchema{
				Schema: &schemas.Schema{Attributes: map[string]interface{}{
					"columns": []common.ColumnDefinition{
						{
							Field: "some.field",
						},
					},
					"verbs": []string{"list", "watch"},
				}},
			}
			originalItems := []unstructured.Unstructured{
				unstructured.Unstructured{
					Object: map[string]interface{}{
						"kind": "apple",
						"metadata": map[string]interface{}{
							"name": "fuji",
						},
						"data": map[string]interface{}{
							"color": "pink",
						},
					},
				},
			}
			originalList := unstructured.UnstructuredList{
				Items: originalItems,
			}
			augmentedList := unstructured.UnstructuredList{
				Items: make([]unstructured.Unstructured, len(originalItems), len(originalItems)),
			}
			copy(augmentedList.Items, originalItems)
			gvk := schema2.GroupVersionKind{
				Group:   "some",
				Version: "test",
				Kind:    "gvk",
			}

			setupContext(req)
			attributes.SetGVK(schema, gvk)
			err := s.AugmentRelationships(req.Context(), gvk, &originalList, nil)
			assert.Nil(t, err)
			assert.Equal(t, augmentedList.Items, originalItems)
		},
	})
	tests = append(tests, testCase{
		description: "Deployments get augmented.",
		test: func(t *testing.T) {
			nsi := &factory.Cache{
				ByOptionsLister: NewMockByOptionsLister(gomock.NewController(t)),
			}
			cg := NewMockClientGetter(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))
			bloi := NewMockByOptionsLister(gomock.NewController(t))
			tb := NewMockTransformBuilder(gomock.NewController(t))
			inf := &informer.Informer{
				ByOptionsLister: bloi,
			}
			c := &factory.Cache{
				ByOptionsLister: inf,
			}
			s := &Store{
				ctx:              context.Background(),
				namespaceCache:   nsi,
				clientGetter:     cg,
				cacheFactory:     cf,
				transformBuilder: tb,
			}
			podSchema := &types.APISchema{
				Schema: &schemas.Schema{
					Attributes: map[string]interface{}{
						"version":    "v1",
						"kind":       "Pod",
						"group":      "",
						"namespaced": true,
						"verbs":      []string{"list", "watch"},
					},
					ResourceMethods: []string{"GET"},
				},
			}
			apiSchemas := &types.APISchemas{
				Schemas: map[string]*types.APISchema{
					"pod": podSchema,
				},
			}
			apiOp := &types.APIRequest{
				Request: &http.Request{
					URL: &url.URL{},
				},
				Schemas: apiSchemas,
			}
			originalItems := []unstructured.Unstructured{
				unstructured.Unstructured{
					Object: map[string]interface{}{
						"kind": "Deployment",
						"metadata": map[string]interface{}{
							"name": "fuji",
						},
						"data": map[string]interface{}{
							"color": "pink",
						},
					},
				},
			}
			originalList := unstructured.UnstructuredList{
				Items: originalItems,
			}
			augmentedList := unstructured.UnstructuredList{
				Items: make([]unstructured.Unstructured, len(originalItems), len(originalItems)),
			}
			gvk := schema2.GroupVersionKind{
				Group:   "apps",
				Version: "v1",
				Kind:    "Deployment",
			}
			podGVK := schema2.GroupVersionKind{
				Group:   "",
				Version: "v1",
				Kind:    "Pod",
			}
			ctx := context.Background()

			copy(augmentedList.Items, originalItems)
			cg.EXPECT().TableAdminClient(apiOp, podSchema, "", &WarningBuffer{}).Return(nil, nil)
			cf.EXPECT().CacheFor(ctx,
				gomock.Any(), // map[string]informer.IndexedField{}
				gomock.Any(),
				gomock.Any(),
				gomock.Any(),
				gomock.Any(), // can't do (*tablelistconvert.Client)(nil),
				attributes.GVK(podSchema),
				attributes.Namespaced(podSchema),
				true, gomock.Any()).Return(c, nil)
			tb.EXPECT().GetTransformFunc(podGVK, gomock.Any(), false, nil).Return(func(obj interface{}) (interface{}, error) { return obj, nil })
			cf.EXPECT().DoneWithCache(c)
			bloi.EXPECT().AugmentList(ctx, &originalList, gomock.Any(), gomock.Any(), true, gomock.Any()).Return(nil)
			err := s.AugmentRelationships(ctx, gvk, &originalList, apiOp)
			assert.Nil(t, err)
		},
	})
	tests = append(tests, testCase{
		description: "Replica sets get augmented.",
		test: func(t *testing.T) {
			nsi := &factory.Cache{
				ByOptionsLister: NewMockByOptionsLister(gomock.NewController(t)),
			}
			cg := NewMockClientGetter(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))
			bloi := NewMockByOptionsLister(gomock.NewController(t))
			tb := NewMockTransformBuilder(gomock.NewController(t))
			inf := &informer.Informer{
				ByOptionsLister: bloi,
			}
			c := &factory.Cache{
				ByOptionsLister: inf,
			}
			s := &Store{
				ctx:              context.Background(),
				namespaceCache:   nsi,
				clientGetter:     cg,
				cacheFactory:     cf,
				transformBuilder: tb,
			}
			podSchema := &types.APISchema{
				Schema: &schemas.Schema{
					Attributes: map[string]interface{}{
						"version":    "v1",
						"kind":       "Pod",
						"group":      "",
						"namespaced": true,
						"verbs":      []string{"list", "watch"},
					},
					ResourceMethods: []string{"GET"},
				},
			}
			apiSchemas := &types.APISchemas{
				Schemas: map[string]*types.APISchema{
					"pod": podSchema,
				},
			}
			apiOp := &types.APIRequest{
				Request: &http.Request{
					URL: &url.URL{},
				},
				Schemas: apiSchemas,
			}
			originalItems := []unstructured.Unstructured{
				unstructured.Unstructured{
					Object: map[string]interface{}{
						"kind": "ReplicaSet",
						"metadata": map[string]interface{}{
							"name": "fuji",
						},
						"data": map[string]interface{}{
							"color": "pink",
						},
					},
				},
			}
			originalList := unstructured.UnstructuredList{
				Items: originalItems,
			}
			augmentedList := unstructured.UnstructuredList{
				Items: make([]unstructured.Unstructured, len(originalItems), len(originalItems)),
			}
			gvk := schema2.GroupVersionKind{
				Group:   "apps",
				Version: "v1",
				Kind:    "ReplicaSet",
			}
			podGVK := schema2.GroupVersionKind{
				Group:   "",
				Version: "v1",
				Kind:    "Pod",
			}
			ctx := context.Background()

			copy(augmentedList.Items, originalItems)
			cg.EXPECT().TableAdminClient(apiOp, podSchema, "", &WarningBuffer{}).Return(nil, nil)
			cf.EXPECT().CacheFor(ctx,
				gomock.Any(), // map[string]informer.IndexedField{}
				gomock.Any(),
				gomock.Any(),
				gomock.Any(),
				gomock.Any(), // can't do (*tablelistconvert.Client)(nil),
				attributes.GVK(podSchema),
				attributes.Namespaced(podSchema),
				true, gomock.Any()).Return(c, nil)
			tb.EXPECT().GetTransformFunc(podGVK, gomock.Any(), false, nil).Return(func(obj interface{}) (interface{}, error) { return obj, nil })
			cf.EXPECT().DoneWithCache(c)
			bloi.EXPECT().AugmentList(ctx, &originalList, gomock.Any(), gomock.Any(), true, gomock.Any()).Return(nil)
			err := s.AugmentRelationships(ctx, gvk, &originalList, apiOp)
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

func TestListByPartitionWithUserAccess(t *testing.T) {
	targetGroup := "ext.cattle.io"
	targetKind := "Token"
	gvk := schema2.GroupVersionKind{
		Group:   targetGroup,
		Version: "v1",
		Kind:    targetKind,
	}
	// This test exercises the ownership filter that (in production) is
	// registered by rancher/rancher's pkg/ext/stores/install.go for its
	// extension-apiserver-backed resources -- register the equivalent
	// filter here so this test doesn't depend on rancher/rancher wiring.
	ownership.Register(gvk, ownership.NewUserIDLabelFilter("cattle.io/user-id"))
	defer ownership.Unregister(gvk)

	type testCase struct {
		description     string
		accessSetSetter func(accessSet *accesscontrol.AccessSet)
		orFilters       []sqltypes.OrFilter
	}
	var tests []testCase
	tests = append(tests, testCase{
		description:     "client ListByPartitions(), with a specified user for a restricted resource should filter for that user",
		accessSetSetter: func(accessSet *accesscontrol.AccessSet) {},
		orFilters: []sqltypes.OrFilter{
			{
				Filters: []sqltypes.Filter{
					{
						Field:   []string{"metadata", "labels", "cattle.io/user-id"},
						Matches: []string{"flip"},
						Op:      sqltypes.Eq,
					},
				},
			},
		},
	})
	tests = append(tests, testCase{
		description: "client ListByPartitions(), with an admin user for a restricted resource will return all items regardless of user",
		accessSetSetter: func(accessSet *accesscontrol.AccessSet) {
			// admins also get this access-set
			accessSet.Add("list",
				schema2.GroupResource{Group: accesscontrol.All, Resource: accesscontrol.All},
				accesscontrol.Access{Namespace: accesscontrol.All, ResourceName: accesscontrol.All},
			)
		},
		orFilters: []sqltypes.OrFilter{},
	})
	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) {
			cg := NewMockClientGetter(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))
			ri := NewMockResourceInterface(gomock.NewController(t))
			bloi := NewMockByOptionsLister(gomock.NewController(t))
			nsi := factory.Cache{
				ByOptionsLister: bloi,
			}
			tb := NewMockTransformBuilder(gomock.NewController(t))
			inf := &informer.Informer{
				ByOptionsLister: bloi,
			}
			c := &factory.Cache{
				ByOptionsLister: inf,
			}
			s := &Store{
				ctx:              context.Background(),
				namespaceCache:   &nsi,
				clientGetter:     cg,
				cacheFactory:     cf,
				transformBuilder: tb,
			}
			var partitions []partition.Partition
			username := "flip"
			accessSet := &accesscontrol.AccessSet{ID: username}
			accessSet.Add("list",
				schema2.GroupResource{Group: targetGroup, Resource: "token"},
				accesscontrol.Access{Namespace: accesscontrol.All, ResourceName: "token"},
			)
			test.accessSetSetter(accessSet)
			apiOpSchemas := &types.APISchemas{}
			accesscontrol.SetAccessSetAttribute(apiOpSchemas, accessSet)
			theRequest := &http.Request{
				URL: &url.URL{},
			}
			userInfo := user.DefaultInfo{Name: username, UID: "Id"}
			requestWithContext := krequest.WithUser(context.Background(), &userInfo)
			theRequest = theRequest.WithContext(requestWithContext)
			apiOp := &types.APIRequest{
				Request: theRequest,
				Schemas: apiOpSchemas,
			}
			theSchema := &types.APISchema{
				Schema: &schemas.Schema{Attributes: map[string]interface{}{
					"columns": []common.ColumnDefinition{
						{
							Field: "some.field",
						},
					},
					"verbs": []string{"list", "watch"},
				}},
			}
			opts := &sqltypes.ListOptions{
				Filters: test.orFilters,
				Pagination: sqltypes.Pagination{
					Page: 1,
				},
			}
			setupContext(apiOp)
			attributes.SetGVK(theSchema, gvk)
			cg.EXPECT().TableAdminClient(apiOp, theSchema, "", &WarningBuffer{}).Return(ri, nil)
			someField := &informer.JSONPathField{Path: []string{"some", "field"}}
			idField := &informer.JSONPathField{Path: []string{"id"}}
			stateField := &informer.JSONPathField{Path: []string{"metadata", "state", "name"}}
			descriptionField := &informer.JSONPathField{Path: []string{"metadata", "annotations", "field.cattle.io/description"}}
			cf.EXPECT().CacheFor(gomock.Cond(isDerivedContext),
				map[string]informer.IndexedField{
					someField.ColumnName():        someField,
					idField.ColumnName():          idField,
					stateField.ColumnName():       stateField,
					descriptionField.ColumnName(): descriptionField,
				},
				gomock.Any(),
				gomock.Any(),
				gomock.Any(),
				&tablelistconvert.Client{ResourceInterface: ri},
				attributes.GVK(theSchema),
				attributes.Namespaced(theSchema),
				true, gomock.Any()).Return(c, nil)
			cf.EXPECT().DoneWithCache(c)
			tb.EXPECT().GetTransformFunc(attributes.GVK(theSchema), gomock.Any(), false, nil).Return(func(obj interface{}) (interface{}, error) { return obj, nil })

			listToReturn := &unstructured.UnstructuredList{
				Items: make([]unstructured.Unstructured, 0, 0),
			}
			bloi.EXPECT().ListByOptions(gomock.Cond(isDerivedContext), opts, partitions, "").Return(listToReturn, len(listToReturn.Items), nil, "", nil)
			_, _, _, _, err := s.ListByPartitions(apiOp, theSchema, partitions)
			assert.Nil(t, err)
		})
	}
}

func TestReset(t *testing.T) {
	type testCase struct {
		description string
		test        func(t *testing.T)
	}
	var tests []testCase
	tests = append(tests, testCase{
		description: "client Reset() with no errors returned should return no errors.",
		test: func(t *testing.T) {
			nsc := &factory.Cache{
				ByOptionsLister: NewMockByOptionsLister(gomock.NewController(t)),
			}
			cg := NewMockClientGetter(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))
			cs := NewMockSchemaColumnSetter(gomock.NewController(t))
			ri := NewMockResourceInterface(gomock.NewController(t))
			tb := NewMockTransformBuilder(gomock.NewController(t))
			nsSchema := &types.APISchema{
				Schema: &schemas.Schema{
					Attributes: map[string]interface{}{
						"group":    "",
						"version":  "v1",
						"kind":     "Namespace",
						"resource": "namespaces",
					},
				},
			}
			sc := NewMockSchemaCollection(gomock.NewController(t))

			s := &Store{
				ctx:              context.Background(),
				namespaceCache:   nsc,
				clientGetter:     cg,
				cacheFactory:     cf,
				columnSetter:     cs,
				cfInitializer:    func() (CacheFactory, error) { return cf, nil },
				transformBuilder: tb,
				schemas:          sc,
			}
			gvk := attributes.GVK(nsSchema)
			cf.EXPECT().Stop(gvk).Return(nil)
			sc.EXPECT().ByGVK(namespaceGVK).Return("namespace")
			sc.EXPECT().Schema("namespace").Return(nsSchema)
			cs.EXPECT().SetColumns(gomock.Any(), gomock.Any()).Return(nil)
			cg.EXPECT().TableAdminClient(nil, nsSchema, "", &WarningBuffer{}).Return(ri, nil)
			idField := &informer.JSONPathField{Path: []string{"id"}}
			stateField := &informer.JSONPathField{Path: []string{"metadata", "state", "name"}}
			descriptionField := &informer.JSONPathField{Path: []string{"metadata", "annotations", "field.cattle.io/description"}}
			displayField := &informer.JSONPathField{Path: []string{"spec", "displayName"}}
			cf.EXPECT().CacheFor(context.Background(),
				map[string]informer.IndexedField{
					idField.ColumnName():          idField,
					stateField.ColumnName():       stateField,
					descriptionField.ColumnName(): descriptionField,
					displayField.ColumnName():     displayField,
				},
				gomock.Any(),
				gomock.Any(),
				gomock.Any(),
				&tablelistconvert.Client{ResourceInterface: ri},
				attributes.GVK(nsSchema),
				false,
				true, gomock.Any()).Return(nsc, nil)
			cf.EXPECT().DoneWithCache(nsc)
			tb.EXPECT().GetTransformFunc(gvk, gomock.Any(), false, nil).Return(func(obj interface{}) (interface{}, error) { return obj, nil })
			err := s.Reset(gvk)
			assert.Nil(t, err)
			assert.Equal(t, nsc, s.namespaceCache)
		},
	})
	tests = append(tests, testCase{
		description: "client Reset() with cache factory Reset() error returned, should return an error.",
		test: func(t *testing.T) {
			cg := NewMockClientGetter(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))
			cs := NewMockSchemaColumnSetter(gomock.NewController(t))
			tb := NewMockTransformBuilder(gomock.NewController(t))

			sc := NewMockSchemaCollection(gomock.NewController(t))
			s := &Store{
				ctx:              context.Background(),
				clientGetter:     cg,
				cacheFactory:     cf,
				columnSetter:     cs,
				cfInitializer:    func() (CacheFactory, error) { return cf, nil },
				transformBuilder: tb,
				schemas:          sc,
			}

			gvk := schema.GroupVersionKind{}
			cf.EXPECT().Stop(gvk).Return(fmt.Errorf("error"))
			err := s.Reset(gvk)
			assert.NotNil(t, err)
		},
	})
	tests = append(tests, testCase{
		description: "client Reset() with column setter error returned, should return an error.",
		test: func(t *testing.T) {
			cg := NewMockClientGetter(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))
			cs := NewMockSchemaColumnSetter(gomock.NewController(t))
			tb := NewMockTransformBuilder(gomock.NewController(t))

			sc := NewMockSchemaCollection(gomock.NewController(t))
			s := &Store{
				ctx:              context.Background(),
				clientGetter:     cg,
				cacheFactory:     cf,
				columnSetter:     cs,
				cfInitializer:    func() (CacheFactory, error) { return cf, nil },
				transformBuilder: tb,
				schemas:          sc,
			}

			nsSchema := &types.APISchema{
				Schema: &schemas.Schema{
					Attributes: map[string]interface{}{
						"group":    "",
						"version":  "v1",
						"kind":     "Namespace",
						"resource": "namespaces",
					},
				},
			}
			gvk := attributes.GVK(nsSchema)

			cf.EXPECT().Stop(gvk).Return(nil)
			sc.EXPECT().ByGVK(namespaceGVK).Return("namespace")
			sc.EXPECT().Schema("namespace").Return(nsSchema)
			cs.EXPECT().SetColumns(gomock.Any(), gomock.Any()).Return(fmt.Errorf("error"))
			err := s.Reset(gvk)
			assert.NotNil(t, err)
		},
	})
	tests = append(tests, testCase{
		description: "client Reset() with column getter TableAdminClient() error returned, should return an error.",
		test: func(t *testing.T) {
			cg := NewMockClientGetter(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))
			cs := NewMockSchemaColumnSetter(gomock.NewController(t))
			tb := NewMockTransformBuilder(gomock.NewController(t))

			sc := NewMockSchemaCollection(gomock.NewController(t))
			s := &Store{
				ctx:              context.Background(),
				clientGetter:     cg,
				cacheFactory:     cf,
				columnSetter:     cs,
				cfInitializer:    func() (CacheFactory, error) { return cf, nil },
				transformBuilder: tb,
				schemas:          sc,
			}
			nsSchema := &types.APISchema{
				Schema: &schemas.Schema{
					Attributes: map[string]interface{}{
						"group":    "",
						"version":  "v1",
						"kind":     "Namespace",
						"resource": "namespaces",
					},
				},
			}
			gvk := attributes.GVK(nsSchema)

			cf.EXPECT().Stop(gvk).Return(nil)
			sc.EXPECT().ByGVK(namespaceGVK).Return("namespace")
			sc.EXPECT().Schema("namespace").Return(nsSchema)
			cs.EXPECT().SetColumns(gomock.Any(), gomock.Any()).Return(nil)
			cg.EXPECT().TableAdminClient(nil, nsSchema, "", &WarningBuffer{}).Return(nil, fmt.Errorf("error"))
			err := s.Reset(gvk)
			assert.NotNil(t, err)
		},
	})
	tests = append(tests, testCase{
		description: "client Reset() with cache factory CacheFor() error returned, should return an error.",
		test: func(t *testing.T) {
			cg := NewMockClientGetter(gomock.NewController(t))
			cf := NewMockCacheFactory(gomock.NewController(t))
			cs := NewMockSchemaColumnSetter(gomock.NewController(t))
			ri := NewMockResourceInterface(gomock.NewController(t))
			tb := NewMockTransformBuilder(gomock.NewController(t))

			sc := NewMockSchemaCollection(gomock.NewController(t))
			s := &Store{
				ctx:              context.Background(),
				clientGetter:     cg,
				cacheFactory:     cf,
				columnSetter:     cs,
				cfInitializer:    func() (CacheFactory, error) { return cf, nil },
				transformBuilder: tb,
				schemas:          sc,
			}
			nsSchema := &types.APISchema{
				Schema: &schemas.Schema{
					Attributes: map[string]interface{}{
						"group":    "",
						"version":  "v1",
						"kind":     "Namespace",
						"resource": "namespaces",
					},
				},
			}
			gvk := attributes.GVK(nsSchema)

			cf.EXPECT().Stop(gvk).Return(nil)
			sc.EXPECT().ByGVK(namespaceGVK).Return("namespace")
			sc.EXPECT().Schema("namespace").Return(nsSchema)
			cs.EXPECT().SetColumns(gomock.Any(), gomock.Any()).Return(nil)
			cg.EXPECT().TableAdminClient(nil, nsSchema, "", &WarningBuffer{}).Return(ri, nil)
			idField := &informer.JSONPathField{Path: []string{"id"}}
			stateField := &informer.JSONPathField{Path: []string{"metadata", "state", "name"}}
			descriptionField := &informer.JSONPathField{Path: []string{"metadata", "annotations", "field.cattle.io/description"}}
			displayField := &informer.JSONPathField{Path: []string{"spec", "displayName"}}
			cf.EXPECT().CacheFor(context.Background(),
				map[string]informer.IndexedField{
					idField.ColumnName():          idField,
					stateField.ColumnName():       stateField,
					descriptionField.ColumnName(): descriptionField,
					displayField.ColumnName():     displayField,
				},
				gomock.Any(),
				gomock.Any(),
				gomock.Any(),
				&tablelistconvert.Client{ResourceInterface: ri},
				attributes.GVK(nsSchema),
				false,
				true, gomock.Any()).Return(nil, fmt.Errorf("error"))
			tb.EXPECT().GetTransformFunc(gvk, gomock.Any(), false, nil).Return(func(obj interface{}) (interface{}, error) { return obj, nil })
			err := s.Reset(gvk)
			assert.NotNil(t, err)
		},
	})
	t.Parallel()
	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) { test.test(t) })
	}
}

func (t *testFactory) TableAdminClientForWatch(ctx *types.APIRequest, schema *types.APISchema, namespace string, warningHandler rest.WarningHandler) (dynamic.ResourceInterface, error) {
	return t.fakeClient.Resource(schema2.GroupVersionResource{}), nil
}

func receiveUntil(wc chan watch.Event, d time.Duration) error {
	timer := time.NewTicker(d)
	defer timer.Stop()
	secretNames := []string{"testsecret1", "testsecret2"}
	errMsgs := []string{"err1", "err2", "err3"}
	for {
		select {
		case event, ok := <-wc:
			if !ok {
				return errors.New("watch chan should not have been closed")
			}

			if event.Type == watch.Error {
				status, ok := event.Object.(*metav1.Status)
				if !ok {
					continue
				}
				if strings.HasSuffix(status.Message, errMsgs[0]) {
					errMsgs = errMsgs[1:]
				}
			}
			secret, ok := event.Object.(*v1.Secret)
			if !ok {
				continue
			}
			if secret.Name == secretNames[0] {
				secretNames = secretNames[1:]
			}
			if len(secretNames) == 0 && len(errMsgs) == 0 {
				return nil
			}
			continue
		case <-timer.C:
			return errors.New("timed out waiting to receiving objects from chan")
		}
	}
}

func TestCreate(t *testing.T) {
	type input struct {
		apiOp  *types.APIRequest
		schema *types.APISchema
		params types.APIObject
	}

	type expected struct {
		value   *unstructured.Unstructured
		warning []types.Warning
		err     error
	}

	testCases := []struct {
		name              string
		namespace         string
		input             input
		expected          expected
		createReactorFunc clientgotesting.ReactionFunc
	}{
		{
			name: "creating resource - namespace scoped",
			input: input{
				apiOp: &types.APIRequest{
					Schema: &types.APISchema{
						Schema: &schemas.Schema{
							ID: "testing",
						},
					},
					Request: &http.Request{URL: &url.URL{}},
				},
				schema: &types.APISchema{
					Schema: &schemas.Schema{
						ID: "testing",
						Attributes: map[string]interface{}{
							"version":    "v1",
							"kind":       "Secret",
							"namespaced": true,
						},
					},
				},
				params: types.APIObject{
					Object: map[string]interface{}{
						"apiVersion": "v1",
						"kind":       "Secret",
						"metadata": map[string]interface{}{
							"name":      "testing-secret",
							"namespace": "testing-ns",
						},
					},
				},
			},
			createReactorFunc: func(action clientgotesting.Action) (handled bool, ret runtime.Object, err error) {
				return false, ret, nil
			},
			expected: expected{
				value: &unstructured.Unstructured{Object: map[string]interface{}{
					"apiVersion": "v1",
					"kind":       "Secret",
					"metadata": map[string]interface{}{
						"name":      "testing-secret",
						"namespace": "testing-ns",
					},
				}},
				warning: []types.Warning{},
				err:     nil,
			},
		},
		{
			name: "creating resource - cluster scoped",
			input: input{
				apiOp: &types.APIRequest{
					Schema: &types.APISchema{
						Schema: &schemas.Schema{
							ID: "testing",
						},
					},
					Request: &http.Request{URL: &url.URL{}},
				},
				schema: &types.APISchema{
					Schema: &schemas.Schema{
						ID: "testing",
						Attributes: map[string]interface{}{
							"version":    "v1",
							"kind":       "Secret",
							"namespaced": false,
						},
					},
				},
				params: types.APIObject{
					Object: map[string]interface{}{
						"apiVersion": "v1",
						"kind":       "Secret",
						"metadata": map[string]interface{}{
							"name": "testing-secret",
						},
					},
				},
			},
			createReactorFunc: func(action clientgotesting.Action) (handled bool, ret runtime.Object, err error) {
				return false, ret, nil
			},
			expected: expected{
				value: &unstructured.Unstructured{Object: map[string]interface{}{
					"apiVersion": "v1",
					"kind":       "Secret",
					"metadata": map[string]interface{}{
						"name": "testing-secret",
					},
				}},
				warning: []types.Warning{},
				err:     nil,
			},
		},
		{
			name: "missing name",
			input: input{
				apiOp: &types.APIRequest{
					Schema: &types.APISchema{
						Schema: &schemas.Schema{
							ID: "testing",
						},
					},
					Request: &http.Request{URL: &url.URL{}},
				},
				schema: &types.APISchema{
					Schema: &schemas.Schema{
						ID: "testing",
						Attributes: map[string]interface{}{
							"version": "v1",
							"kind":    "Secret",
						},
					},
				},
				params: types.APIObject{
					Object: map[string]interface{}{
						"apiVersion": "v1",
						"kind":       "Secret",
						"metadata": map[string]interface{}{
							"namespace":    "testing-ns",
							"generateName": "testing-gen-name",
						},
					},
				},
			},
			createReactorFunc: func(action clientgotesting.Action) (handled bool, ret runtime.Object, err error) {
				return false, ret, nil
			},
			expected: expected{
				value: &unstructured.Unstructured{Object: map[string]interface{}{
					"apiVersion": "v1",
					"kind":       "Secret",
					"metadata": map[string]interface{}{
						"generateName": "testing-gen-name",
						"namespace":    "testing-ns",
					},
				}},
				warning: []types.Warning{},
				err:     nil,
			},
		},
		{
			name: "missing name / generateName",
			input: input{
				apiOp: &types.APIRequest{
					Schema: &types.APISchema{
						Schema: &schemas.Schema{
							ID: "testing",
						},
					},
					Request: &http.Request{URL: &url.URL{}},
				},
				schema: &types.APISchema{
					Schema: &schemas.Schema{
						ID: "testing",
						Attributes: map[string]interface{}{
							"version": "v1",
							"kind":    "Secret",
						},
					},
				},
				params: types.APIObject{
					Object: map[string]interface{}{
						"apiVersion": "v1",
						"kind":       "Secret",
						"metadata": map[string]interface{}{
							"namespace": "testing-ns",
						},
					},
				},
			},
			createReactorFunc: func(action clientgotesting.Action) (handled bool, ret runtime.Object, err error) {
				return false, ret, nil
			},
			expected: expected{
				value: &unstructured.Unstructured{Object: map[string]interface{}{
					"apiVersion": "v1",
					"kind":       "Secret",
					"metadata": map[string]interface{}{
						"generateName": "s-",
						"namespace":    "testing-ns",
					},
				}},
				warning: []types.Warning{},
				err:     nil,
			},
		},
		{
			name: "missing namespace in the params / should copy from apiOp",
			input: input{
				apiOp: &types.APIRequest{
					Schema: &types.APISchema{
						Schema: &schemas.Schema{
							ID: "testing",
						},
					},
					Namespace: "testing-ns",
					Request:   &http.Request{URL: &url.URL{}},
				},
				schema: &types.APISchema{
					Schema: &schemas.Schema{
						ID: "testing",
						Attributes: map[string]interface{}{
							"version":    "v1",
							"kind":       "Secret",
							"namespaced": true,
						},
					},
				},
				params: types.APIObject{
					Object: map[string]interface{}{
						"apiVersion": "v1",
						"kind":       "Secret",
						"metadata": map[string]interface{}{
							"name": "testing-secret",
						},
					},
				},
			},
			createReactorFunc: func(action clientgotesting.Action) (handled bool, ret runtime.Object, err error) {
				return false, ret, nil
			},
			expected: expected{
				value: &unstructured.Unstructured{Object: map[string]interface{}{
					"apiVersion": "v1",
					"kind":       "Secret",
					"metadata": map[string]interface{}{
						"name":      "testing-secret",
						"namespace": "testing-ns",
					},
				}},
				warning: []types.Warning{},
				err:     nil,
			},
		},
		{
			name: "missing namespace - namespace scoped",
			input: input{
				apiOp: &types.APIRequest{
					Schema: &types.APISchema{
						Schema: &schemas.Schema{
							ID: "testing",
						},
					},
					Request: &http.Request{URL: &url.URL{}},
				},
				schema: &types.APISchema{
					Schema: &schemas.Schema{
						ID: "testing",
						Attributes: map[string]interface{}{
							"namespaced": true,
						},
					},
				},
				params: types.APIObject{},
			},
			expected: expected{
				value:   nil,
				warning: nil,
				err: apierror.NewAPIError(
					validation.InvalidBodyContent,
					errNamespaceRequired,
				),
			},
		},
		{
			name: "error response",
			input: input{
				apiOp: &types.APIRequest{
					Schema: &types.APISchema{
						Schema: &schemas.Schema{
							ID: "testing",
						},
					},
					Request: &http.Request{URL: &url.URL{}},
				},
				schema: &types.APISchema{
					Schema: &schemas.Schema{
						ID: "testing",
						Attributes: map[string]interface{}{
							"version":    "v1",
							"kind":       "Secret",
							"namespaced": true,
						},
					},
				},
				params: types.APIObject{
					Object: map[string]interface{}{
						"apiVersion": "v1",
						"kind":       "Secret",
						"metadata": map[string]interface{}{
							"name":      "testing-secret",
							"namespace": "testing-ns",
						},
					},
				},
			},
			createReactorFunc: func(action clientgotesting.Action) (handled bool, ret runtime.Object, err error) {
				return true, nil, apierrors.NewUnauthorized("sample reason")
			},
			expected: expected{
				value:   nil,
				warning: []types.Warning{},
				err:     apierrors.NewUnauthorized("sample reason"),
			},
		},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			testClientFactory, err := client.NewFactory(&rest.Config{}, false)
			assert.Nil(t, err)

			fakeClient := fake.NewSimpleDynamicClient(runtime.NewScheme())

			if tt.createReactorFunc != nil {
				fakeClient.PrependReactor("create", "*", tt.createReactorFunc)
			}

			testStore := Store{
				clientGetter: &testFactory{Factory: testClientFactory,
					fakeClient: fakeClient,
				},
			}

			value, warning, err := testStore.Create(tt.input.apiOp, tt.input.schema, tt.input.params)

			assert.Equal(t, tt.expected.value, value)
			assert.Equal(t, tt.expected.warning, warning)
			assert.Equal(t, tt.expected.err, err)
		})
	}
}

func TestUpdate(t *testing.T) {
	type input struct {
		apiOp  *types.APIRequest
		schema *types.APISchema
		params types.APIObject
		id     string
	}

	type expected struct {
		value   *unstructured.Unstructured
		warning []types.Warning
		err     error
	}

	sampleCreateInput := input{
		apiOp: &types.APIRequest{
			Request: &http.Request{
				URL:    &url.URL{},
				Method: http.MethodPost,
			},
			Schema: &types.APISchema{
				Schema: &schemas.Schema{
					ID: "testing",
				},
			},
			Method: http.MethodPost,
		},
		schema: &types.APISchema{
			Schema: &schemas.Schema{
				ID: "testing",
				Attributes: map[string]interface{}{
					"kind":       "Secret",
					"version":    "v1",
					"namespaced": true,
				},
			},
		},
		params: types.APIObject{
			Object: map[string]interface{}{
				"kind":       "Secret",
				"apiVersion": "v1",
				"metadata": map[string]interface{}{
					"name":            "testing-secret",
					"namespace":       "testing-ns",
					"resourceVersion": "1",
				},
			},
		},
	}

	testCases := []struct {
		name               string
		updateCallbackFunc clientgotesting.ReactionFunc
		createInput        *input
		updateInput        input
		expected           expected
	}{
		{
			name: "update - usual request",
			updateCallbackFunc: func(action clientgotesting.Action) (handled bool, ret runtime.Object, err error) {
				return false, ret, nil
			},
			createInput: &sampleCreateInput,
			updateInput: input{
				apiOp: &types.APIRequest{
					Request: &http.Request{
						URL:    &url.URL{},
						Method: http.MethodPut,
					},
					Schema: &types.APISchema{
						Schema: &schemas.Schema{
							ID: "testing",
						},
					},
					Method: http.MethodPut,
				},

				schema: &types.APISchema{
					Schema: &schemas.Schema{
						ID: "testing",
						Attributes: map[string]interface{}{
							"version":    "v2",
							"kind":       "Secret",
							"namespaced": true,
						},
					},
				},
				params: types.APIObject{
					Object: map[string]interface{}{
						"apiVersion": "v2",
						"kind":       "Secret",
						"metadata": map[string]interface{}{
							"name":            "testing-secret",
							"namespace":       "testing-ns",
							"resourceVersion": "1",
						},
					},
				},
			},
			expected: expected{
				value: &unstructured.Unstructured{Object: map[string]interface{}{
					"apiVersion": "v2",
					"kind":       "Secret",
					"metadata": map[string]interface{}{
						"name":            "testing-secret",
						"namespace":       "testing-ns",
						"resourceVersion": "1",
					},
				}},
				warning: []types.Warning{},
				err:     nil,
			},
		},
		{
			name: "update - different apiVersion and kind (params and schema) - should copy from schema",
			updateCallbackFunc: func(action clientgotesting.Action) (handled bool, ret runtime.Object, err error) {
				return false, ret, nil
			},
			createInput: &sampleCreateInput,
			updateInput: input{
				apiOp: &types.APIRequest{
					Request: &http.Request{
						URL:    &url.URL{},
						Method: http.MethodPut,
					},
					Schema: &types.APISchema{
						Schema: &schemas.Schema{
							ID: "testing",
						},
					},
					Method: http.MethodPut,
				},

				schema: &types.APISchema{
					Schema: &schemas.Schema{
						ID: "testing",
						Attributes: map[string]interface{}{
							"version":    "v2",
							"kind":       "Secret",
							"namespaced": true,
						},
					},
				},
				params: types.APIObject{
					Object: map[string]interface{}{
						"apiVersion": "v1",
						"kind":       "ConfigMap",
						"metadata": map[string]interface{}{
							"name":            "testing-secret",
							"namespace":       "testing-ns",
							"resourceVersion": "1",
						},
					},
				},
			},
			expected: expected{
				value: &unstructured.Unstructured{Object: map[string]interface{}{
					"apiVersion": "v2",
					"kind":       "Secret",
					"metadata": map[string]interface{}{
						"name":            "testing-secret",
						"namespace":       "testing-ns",
						"resourceVersion": "1",
					},
				}},
				warning: []types.Warning{},
				err:     nil,
			},
		},
		{
			name: "update - missing apiVersion and kind in params - should copy from schema",
			updateCallbackFunc: func(action clientgotesting.Action) (handled bool, ret runtime.Object, err error) {
				return false, ret, nil
			},
			createInput: &sampleCreateInput,
			updateInput: input{
				apiOp: &types.APIRequest{
					Request: &http.Request{
						URL:    &url.URL{},
						Method: http.MethodPost,
					},
					Schema: &types.APISchema{
						Schema: &schemas.Schema{
							ID: "testing",
						},
					},
					Method: http.MethodPost,
				},

				schema: &types.APISchema{
					Schema: &schemas.Schema{
						ID: "testing",
						Attributes: map[string]interface{}{
							"version":    "v2",
							"kind":       "Secret",
							"namespaced": true,
						},
					},
				},
				params: types.APIObject{
					Object: map[string]interface{}{
						"metadata": map[string]interface{}{
							"name":            "testing-secret",
							"namespace":       "testing-ns",
							"resourceVersion": "1",
						},
					},
				},
			},
			expected: expected{
				value: &unstructured.Unstructured{Object: map[string]interface{}{
					"apiVersion": "v2",
					"kind":       "Secret",
					"metadata": map[string]interface{}{
						"name":            "testing-secret",
						"namespace":       "testing-ns",
						"resourceVersion": "1",
					},
				}},
				warning: []types.Warning{},
				err:     nil,
			},
		},
		{
			name: "update - missing resource version",
			updateCallbackFunc: func(action clientgotesting.Action) (handled bool, ret runtime.Object, err error) {
				return false, ret, nil
			},
			updateInput: input{
				apiOp: &types.APIRequest{
					Request: &http.Request{
						URL:    &url.URL{},
						Method: http.MethodPut,
					},
					Schema: &types.APISchema{
						Schema: &schemas.Schema{
							ID: "testing",
						},
					},
					Method: http.MethodPut,
				},

				schema: &types.APISchema{
					Schema: &schemas.Schema{
						ID: "testing",
						Attributes: map[string]interface{}{
							"version":    "v1",
							"kind":       "Secret",
							"namespaced": true,
						},
					},
				},
				params: types.APIObject{
					Object: map[string]interface{}{
						"apiVersion": "v1",
						"kind":       "Secret",
						"metadata": map[string]interface{}{
							"name":      "testing-secret",
							"namespace": "testing-ns",
						},
					},
				},
			},
			expected: expected{
				value:   nil,
				warning: nil,
				err:     errors.New(errResourceVersionRequired),
			},
		},
		{
			name: "update - error request",
			updateCallbackFunc: func(action clientgotesting.Action) (handled bool, ret runtime.Object, err error) {
				return true, nil, apierrors.NewUnauthorized("sample reason")
			},
			createInput: &sampleCreateInput,
			updateInput: input{
				apiOp: &types.APIRequest{
					Request: &http.Request{
						URL:    &url.URL{},
						Method: http.MethodPut,
					},
					Schema: &types.APISchema{
						Schema: &schemas.Schema{
							ID: "testing",
						},
					},
					Method: http.MethodPut,
				},

				schema: &types.APISchema{
					Schema: &schemas.Schema{
						ID: "testing",
						Attributes: map[string]interface{}{
							"kind":       "Secret",
							"namespaced": true,
						},
					},
				},
				params: types.APIObject{
					Object: map[string]interface{}{
						"apiVersion": "v2",
						"metadata": map[string]interface{}{
							"name":            "testing-secret",
							"namespace":       "testing-ns",
							"resourceVersion": "1",
						},
					},
				},
			},
			expected: expected{
				value:   nil,
				warning: nil,
				err:     apierrors.NewUnauthorized("sample reason"),
			},
		},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			testClientFactory, err := client.NewFactory(&rest.Config{}, false)
			assert.NoError(t, err)

			fakeClient := fake.NewSimpleDynamicClient(runtime.NewScheme())

			if tt.updateCallbackFunc != nil {
				fakeClient.PrependReactor("update", "*", tt.updateCallbackFunc)
			}

			testStore := Store{
				clientGetter: &testFactory{Factory: testClientFactory,
					fakeClient: fakeClient,
				},
			}

			// Creating the object first, so we can update it later (this function is not the SUT)
			if tt.createInput != nil {
				_, _, err = testStore.Create(tt.createInput.apiOp, tt.createInput.schema, tt.createInput.params)
				assert.NoError(t, err)
			}

			value, warning, err := testStore.Update(tt.updateInput.apiOp, tt.updateInput.schema, tt.updateInput.params, tt.updateInput.id)

			assert.Equal(t, tt.expected.value, value)
			assert.Equal(t, tt.expected.warning, warning)

			if tt.expected.err != nil {
				assert.Equal(t, tt.expected.err.Error(), err.Error())
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestPatch(t *testing.T) {
	type input struct {
		apiOp  *types.APIRequest
		schema *types.APISchema
		params types.APIObject
		id     string
	}

	type expected struct {
		patchType apitypes.PatchType
		resp      *unstructured.Unstructured
		warning   []types.Warning
		err       error
	}

	testCases := []struct {
		name              string
		input             input
		expected          expected
		expectedPatchBody string
	}{
		{
			name: "default content-type uses strategic merge patch",
			input: input{
				apiOp: &types.APIRequest{
					Schema: &types.APISchema{
						Schema: &schemas.Schema{ID: "testing"},
					},
					Request: &http.Request{
						URL:    &url.URL{},
						Method: http.MethodPatch,
						Body:   io.NopCloser(strings.NewReader(`{"metadata":{"labels":{"a":"b"}}}`)),
						Header: http.Header{},
					},
					Method: http.MethodPatch,
				},
				schema: &types.APISchema{
					Schema: &schemas.Schema{
						ID: "testing",
						Attributes: map[string]interface{}{
							"version":    "v1",
							"kind":       "Secret",
							"namespaced": true,
						},
					},
				},
				params: types.APIObject{Object: map[string]interface{}{"metadata": map[string]interface{}{"namespace": "testing-ns"}}},
				id:     "testing-secret",
			},
			expectedPatchBody: `{"metadata":{"labels":{"a":"b"}}}`,
			expected: expected{
				patchType: apitypes.StrategicMergePatchType,
				resp: &unstructured.Unstructured{Object: map[string]interface{}{
					"apiVersion": "v1",
					"kind":       "Secret",
					"metadata": map[string]interface{}{
						"name": "testing-secret",
					},
				}},
				warning: []types.Warning{},
				err:     nil,
			},
		},
		{
			name: "merge patch content-type is respected",
			input: input{
				apiOp: &types.APIRequest{
					Schema: &types.APISchema{
						Schema: &schemas.Schema{ID: "testing"},
					},
					Request: &http.Request{
						URL:    &url.URL{},
						Method: http.MethodPatch,
						Body:   io.NopCloser(strings.NewReader(`{"metadata":{"labels":{"a":"b"}}}`)),
						Header: http.Header{"Content-Type": []string{string(apitypes.MergePatchType)}},
					},
					Method: http.MethodPatch,
				},
				schema: &types.APISchema{
					Schema: &schemas.Schema{
						ID: "testing",
						Attributes: map[string]interface{}{
							"version":    "v1",
							"kind":       "Secret",
							"namespaced": true,
						},
					},
				},
				params: types.APIObject{Object: map[string]interface{}{"metadata": map[string]interface{}{"namespace": "testing-ns"}}},
				id:     "testing-secret",
			},
			expectedPatchBody: `{"metadata":{"labels":{"a":"b"}}}`,
			expected: expected{
				patchType: apitypes.MergePatchType,
				resp: &unstructured.Unstructured{Object: map[string]interface{}{
					"apiVersion": "v1",
					"kind":       "Secret",
					"metadata": map[string]interface{}{
						"name": "testing-secret",
					},
				}},
				warning: []types.Warning{},
				err:     nil,
			},
		},
		{
			name: "json patch content-type is respected",
			input: input{
				apiOp: &types.APIRequest{
					Schema: &types.APISchema{
						Schema: &schemas.Schema{ID: "testing"},
					},
					Request: &http.Request{
						URL:    &url.URL{},
						Method: http.MethodPatch,
						Body:   io.NopCloser(strings.NewReader(`[{"op":"replace","path":"/metadata/labels/a","value":"b"}]`)),
						Header: http.Header{"Content-Type": []string{string(apitypes.JSONPatchType)}},
					},
					Method: http.MethodPatch,
				},
				schema: &types.APISchema{
					Schema: &schemas.Schema{
						ID: "testing",
						Attributes: map[string]interface{}{
							"version":    "v1",
							"kind":       "Secret",
							"namespaced": true,
						},
					},
				},
				params: types.APIObject{Object: map[string]interface{}{"metadata": map[string]interface{}{"namespace": "testing-ns"}}},
				id:     "testing-secret",
			},
			expectedPatchBody: `[{"op":"replace","path":"/metadata/labels/a","value":"b"}]`,
			expected: expected{
				patchType: apitypes.JSONPatchType,
				resp: &unstructured.Unstructured{Object: map[string]interface{}{
					"apiVersion": "v1",
					"kind":       "Secret",
					"metadata": map[string]interface{}{
						"name": "testing-secret",
					},
				}},
				warning: []types.Warning{},
				err:     nil,
			},
		},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			testClientFactory, err := client.NewFactory(&rest.Config{}, false)
			assert.NoError(t, err)

			fakeClient := fake.NewSimpleDynamicClient(runtime.NewScheme())

			var gotPatchType apitypes.PatchType
			var gotPatch []byte

			fakeClient.PrependReactor("patch", "*", func(action clientgotesting.Action) (handled bool, ret runtime.Object, err error) {
				patchAction, ok := action.(clientgotesting.PatchAction)
				if !ok {
					return true, nil, fmt.Errorf("unexpected patch action type %T", action)
				}

				gotPatchType = patchAction.GetPatchType()
				gotPatch = patchAction.GetPatch()

				return true, tt.expected.resp, tt.expected.err
			})

			testStore := Store{
				clientGetter: &testFactory{Factory: testClientFactory,
					fakeClient: fakeClient,
				},
			}

			value, warning, err := testStore.Update(tt.input.apiOp, tt.input.schema, tt.input.params, tt.input.id)

			assert.Equal(t, tt.expected.patchType, gotPatchType)
			if tt.expected.patchType == apitypes.StrategicMergePatchType {
				var expectedJSON map[string]interface{}
				var actualJSON map[string]interface{}
				assert.NoError(t, json.Unmarshal([]byte(tt.expectedPatchBody), &expectedJSON))
				assert.NoError(t, json.Unmarshal(gotPatch, &actualJSON))
				assert.Equal(t, expectedJSON, actualJSON)
			} else {
				assert.True(t, bytes.Equal([]byte(tt.expectedPatchBody), gotPatch))
			}

			assert.Equal(t, tt.expected.resp, value)
			assert.Equal(t, tt.expected.warning, warning)
			assert.Equal(t, tt.expected.err, err)
		})
	}
}

// TestPatchFallsBackToAPIOpNamespace verifies that PATCH against a namespaced
// resource uses apiOp.Namespace when the body has none.
func TestPatchFallsBackToAPIOpNamespace(t *testing.T) {
	testClientFactory, err := client.NewFactory(&rest.Config{}, false)
	assert.NoError(t, err)

	fakeClient := fake.NewSimpleDynamicClient(runtime.NewScheme())
	var gotNamespace string
	fakeClient.PrependReactor("patch", "*", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		gotNamespace = action.(clientgotesting.PatchAction).GetNamespace()
		return true, &unstructured.Unstructured{}, nil
	})

	s := Store{clientGetter: &testFactory{Factory: testClientFactory, fakeClient: fakeClient}}

	apiOp := &types.APIRequest{
		Schema: &types.APISchema{Schema: &schemas.Schema{ID: "testing"}},
		Request: &http.Request{
			URL:    &url.URL{},
			Method: http.MethodPatch,
			Body:   io.NopCloser(strings.NewReader(`{}`)),
			Header: http.Header{},
		},
		Method:    http.MethodPatch,
		Namespace: "testing-ns",
	}
	schema := &types.APISchema{Schema: &schemas.Schema{
		ID:         "testing",
		Attributes: map[string]interface{}{"version": "v1", "kind": "Secret", "namespaced": true},
	}}

	_, _, err = s.Update(apiOp, schema, types.APIObject{}, "testing-secret")
	assert.NoError(t, err)
	assert.Equal(t, "testing-ns", gotNamespace)
}

func TestCacheForRetriesOnConcurrentReset(t *testing.T) {
	cg := NewMockClientGetter(gomock.NewController(t))
	cf := NewMockCacheFactory(gomock.NewController(t))
	ri := NewMockResourceInterface(gomock.NewController(t))
	tb := NewMockTransformBuilder(gomock.NewController(t))
	bloi := NewMockByOptionsLister(gomock.NewController(t))
	c := &factory.Cache{ByOptionsLister: &informer.Informer{ByOptionsLister: bloi}}

	s := &Store{
		clientGetter:     cg,
		cacheFactory:     cf,
		transformBuilder: tb,
	}

	apiOp := &types.APIRequest{Request: &http.Request{URL: &url.URL{}}}
	apiSchema := &types.APISchema{
		Schema: &schemas.Schema{Attributes: map[string]interface{}{
			"verbs": []string{"list", "watch"},
		}},
	}
	gvk := schema2.GroupVersionKind{Group: "some", Version: "test", Kind: "gvk"}
	attributes.SetGVK(apiSchema, gvk)

	cg.EXPECT().TableAdminClient(apiOp, apiSchema, "", &WarningBuffer{}).Return(ri, nil)
	tb.EXPECT().GetTransformFunc(gvk, gomock.Any(), false, nil).
		Times(2).
		Return(func(obj interface{}) (interface{}, error) { return obj, nil })

	gomock.InOrder(
		// First call races with a concurrent schema Stop() and should be retried, not failed.
		cf.EXPECT().CacheFor(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gvk, gomock.Any(), gomock.Any(), gomock.Any()).
			Return(nil, fmt.Errorf("cache context canceled while waiting for SQL cache sync for %v: %w", gvk, factory.ErrCacheReset)),
		cf.EXPECT().CacheFor(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gvk, gomock.Any(), gomock.Any(), gomock.Any()).
			Return(c, nil),
	)

	got, err := s.cacheFor(context.Background(), apiOp, apiSchema)
	assert.NoError(t, err)
	assert.Equal(t, c, got)
}

func TestCacheForDoesNotRetryOnOtherErrors(t *testing.T) {
	cg := NewMockClientGetter(gomock.NewController(t))
	cf := NewMockCacheFactory(gomock.NewController(t))
	ri := NewMockResourceInterface(gomock.NewController(t))
	tb := NewMockTransformBuilder(gomock.NewController(t))

	s := &Store{
		clientGetter:     cg,
		cacheFactory:     cf,
		transformBuilder: tb,
	}

	apiOp := &types.APIRequest{Request: &http.Request{URL: &url.URL{}}}
	apiSchema := &types.APISchema{
		Schema: &schemas.Schema{Attributes: map[string]interface{}{
			"verbs": []string{"list", "watch"},
		}},
	}
	gvk := schema2.GroupVersionKind{Group: "some", Version: "test", Kind: "gvk"}
	attributes.SetGVK(apiSchema, gvk)

	cg.EXPECT().TableAdminClient(apiOp, apiSchema, "", &WarningBuffer{}).Return(ri, nil)
	tb.EXPECT().GetTransformFunc(gvk, gomock.Any(), false, nil).
		Return(func(obj interface{}) (interface{}, error) { return obj, nil })

	// An unrelated, non-retryable error should be surfaced immediately, with no retry.
	cf.EXPECT().CacheFor(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gvk, gomock.Any(), gomock.Any(), gomock.Any()).
		Times(1).
		Return(nil, errors.New("boom"))

	_, err := s.cacheFor(context.Background(), apiOp, apiSchema)
	assert.Error(t, err)
}

func TestCacheForRetriesWithFreshSchemaOnErrCacheReset(t *testing.T) {
	cg := NewMockClientGetter(gomock.NewController(t))
	cf := NewMockCacheFactory(gomock.NewController(t))
	ri := NewMockResourceInterface(gomock.NewController(t))
	tb := NewMockTransformBuilder(gomock.NewController(t))
	sc := NewMockSchemaCollection(gomock.NewController(t))
	bloi := NewMockByOptionsLister(gomock.NewController(t))
	c := &factory.Cache{ByOptionsLister: &informer.Informer{ByOptionsLister: bloi}}

	s := &Store{
		clientGetter:     cg,
		cacheFactory:     cf,
		transformBuilder: tb,
		schemas:          sc,
	}

	apiOp := &types.APIRequest{Request: &http.Request{URL: &url.URL{}}}
	gvk := schema2.GroupVersionKind{Group: "some", Version: "test", Kind: "gvk"}
	newSchema := func(id string) *types.APISchema {
		s := &types.APISchema{Schema: &schemas.Schema{ID: id, Attributes: map[string]interface{}{
			"verbs": []string{"list", "watch"},
		}}}
		attributes.SetGVK(s, gvk)
		return s
	}
	staleSchema := newSchema("stale")
	freshSchema := newSchema("fresh")

	cg.EXPECT().TableAdminClient(apiOp, staleSchema, "", &WarningBuffer{}).Return(ri, nil)
	sc.EXPECT().Schema("stale").Return(staleSchema).Times(1)
	sc.EXPECT().Schema("stale").Return(freshSchema).AnyTimes()
	tb.EXPECT().GetTransformFunc(gvk, gomock.Any(), false, nil).
		Times(2).
		Return(func(obj interface{}) (interface{}, error) { return obj, nil })

	gomock.InOrder(
		cf.EXPECT().CacheFor(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gvk, gomock.Any(), gomock.Any(), gomock.Any()).
			Return(nil, fmt.Errorf("creating informer for %v: %w", gvk, factory.ErrCacheReset)),
		cf.EXPECT().CacheFor(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gvk, gomock.Any(), gomock.Any(), gomock.Any()).
			Return(c, nil),
	)

	got, err := s.cacheFor(context.Background(), apiOp, staleSchema)
	assert.NoError(t, err)
	assert.Equal(t, c, got)
}

func TestCacheConfigChanged(t *testing.T) {
	mk := func(cols []common.ColumnDefinition) *types.APISchema {
		s := &types.APISchema{Schema: &schemas.Schema{}}
		attributes.SetColumns(s, cols)
		return s
	}
	age := []common.ColumnDefinition{{TableColumnDefinition: metav1.TableColumnDefinition{Name: "Age", Type: "date"}, Field: "$.metadata.fields[1]"}}
	foo := []common.ColumnDefinition{{TableColumnDefinition: metav1.TableColumnDefinition{Name: "Foo", Type: "string"}, Field: "$.metadata.fields[1]"}}

	assert.False(t, cacheConfigChanged(mk(age), mk(age)))
	assert.True(t, cacheConfigChanged(mk(age), mk(foo)))
}

func newCacheSchema(id, col string, gvk schema2.GroupVersionKind) *types.APISchema {
	sch := &types.APISchema{Schema: &schemas.Schema{ID: id, Attributes: map[string]interface{}{
		"verbs": []string{"list", "watch"},
	}}}
	attributes.SetGVK(sch, gvk)
	attributes.SetColumns(sch, []common.ColumnDefinition{{
		TableColumnDefinition: metav1.TableColumnDefinition{Name: col},
		Field:                 "$.metadata.fields[1]",
	}})
	return sch
}

// A schema refresh landing while the informer is being built leaves the informer configured from
// the old schema, so cacheFor must reset the GVK and rebuild it.
func TestCacheForResetsWhenSchemaChangesDuringBuild(t *testing.T) {
	cg := NewMockClientGetter(gomock.NewController(t))
	cf := NewMockCacheFactory(gomock.NewController(t))
	ri := NewMockResourceInterface(gomock.NewController(t))
	tb := NewMockTransformBuilder(gomock.NewController(t))
	sc := NewMockSchemaCollection(gomock.NewController(t))
	bloi := NewMockByOptionsLister(gomock.NewController(t))
	c := &factory.Cache{ByOptionsLister: &informer.Informer{ByOptionsLister: bloi}}

	s := &Store{clientGetter: cg, cacheFactory: cf, transformBuilder: tb, schemas: sc}
	gvk := schema2.GroupVersionKind{Group: "some", Version: "test", Kind: "gvk"}
	oldSchema := newCacheSchema("some.gvk", "Age", gvk)
	newSchema := newCacheSchema("some.gvk", "Foo", gvk)

	cg.EXPECT().TableAdminClient(gomock.Any(), gomock.Any(), "", gomock.Any()).Return(ri, nil).Times(2)
	tb.EXPECT().GetTransformFunc(gvk, gomock.Any(), false, gomock.Any()).
		Return(func(obj interface{}) (interface{}, error) { return obj, nil }).Times(2)

	gomock.InOrder(
		sc.EXPECT().Schema("some.gvk").Return(oldSchema), // configuration read before the build
		sc.EXPECT().Schema("some.gvk").Return(newSchema), // a refresh landed during the build
		sc.EXPECT().Schema("some.gvk").Return(newSchema), // retry: configuration read
		sc.EXPECT().Schema("some.gvk").Return(newSchema), // retry: still current, keep the cache
	)
	gomock.InOrder(
		cf.EXPECT().CacheFor(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gvk, gomock.Any(), gomock.Any(), gomock.Any()).Return(c, nil),
		cf.EXPECT().DoneWithCache(c),
		cf.EXPECT().Stop(gvk).Return(nil),
		cf.EXPECT().CacheFor(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gvk, gomock.Any(), gomock.Any(), gomock.Any()).Return(c, nil),
	)

	got, err := s.cacheFor(context.Background(), &types.APIRequest{Request: &http.Request{URL: &url.URL{}}}, oldSchema)
	assert.NoError(t, err)
	assert.Equal(t, c, got)
}

// A request carrying a schema copy that predates a refresh must not reset a cache that was already
// rebuilt from the current schema, otherwise every in-flight request would reset the same GVK.
func TestCacheForDoesNotResetForStaleRequestSchema(t *testing.T) {
	cg := NewMockClientGetter(gomock.NewController(t))
	cf := NewMockCacheFactory(gomock.NewController(t))
	ri := NewMockResourceInterface(gomock.NewController(t))
	tb := NewMockTransformBuilder(gomock.NewController(t))
	sc := NewMockSchemaCollection(gomock.NewController(t))
	bloi := NewMockByOptionsLister(gomock.NewController(t))
	c := &factory.Cache{ByOptionsLister: &informer.Informer{ByOptionsLister: bloi}}

	s := &Store{clientGetter: cg, cacheFactory: cf, transformBuilder: tb, schemas: sc}
	gvk := schema2.GroupVersionKind{Group: "some", Version: "test", Kind: "gvk"}
	staleRequestSchema := newCacheSchema("some.gvk", "Age", gvk)
	currentSchema := newCacheSchema("some.gvk", "Foo", gvk)

	sc.EXPECT().Schema("some.gvk").Return(currentSchema).Times(2)
	cg.EXPECT().TableAdminClient(gomock.Any(), gomock.Any(), "", gomock.Any()).Return(ri, nil)
	tb.EXPECT().GetTransformFunc(gvk, gomock.Any(), false, gomock.Any()).
		Return(func(obj interface{}) (interface{}, error) { return obj, nil })
	// Exactly one CacheFor, and no Stop: the cache is already built from the current schema.
	cf.EXPECT().CacheFor(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gvk, gomock.Any(), gomock.Any(), gomock.Any()).Return(c, nil)

	got, err := s.cacheFor(context.Background(), &types.APIRequest{Request: &http.Request{URL: &url.URL{}}}, staleRequestSchema)
	assert.NoError(t, err)
	assert.Equal(t, c, got)
}

// When the creation is retried after a cache reset and the retry picks up a newer schema, the cache is already
// configured from the current schema, so it must not be compared against the schema read before the retry and reset again.
func TestCacheForDoesNotResetWhenRetryUsedNewerSchema(t *testing.T) {
	cg := NewMockClientGetter(gomock.NewController(t))
	cf := NewMockCacheFactory(gomock.NewController(t))
	ri := NewMockResourceInterface(gomock.NewController(t))
	tb := NewMockTransformBuilder(gomock.NewController(t))
	sc := NewMockSchemaCollection(gomock.NewController(t))
	bloi := NewMockByOptionsLister(gomock.NewController(t))
	c := &factory.Cache{ByOptionsLister: &informer.Informer{ByOptionsLister: bloi}}

	s := &Store{clientGetter: cg, cacheFactory: cf, transformBuilder: tb, schemas: sc}
	gvk := schema2.GroupVersionKind{Group: "some", Version: "test", Kind: "gvk"}
	oldSchema := newCacheSchema("some.gvk", "Age", gvk)
	newSchema := newCacheSchema("some.gvk", "Foo", gvk)

	cg.EXPECT().TableAdminClient(gomock.Any(), gomock.Any(), "", gomock.Any()).Return(ri, nil)
	tb.EXPECT().GetTransformFunc(gvk, gomock.Any(), false, gomock.Any()).
		Return(func(obj interface{}) (interface{}, error) { return obj, nil }).Times(2)

	gomock.InOrder(
		sc.EXPECT().Schema("some.gvk").Return(oldSchema), // configuration read before the first attempt
		sc.EXPECT().Schema("some.gvk").Return(newSchema), // the retry after the reset picks up the newer schema
		sc.EXPECT().Schema("some.gvk").Return(newSchema), // post-build check: still current
	)
	// No DoneWithCache or Stop: the cache returned by the retry is already built from the current schema.
	gomock.InOrder(
		cf.EXPECT().CacheFor(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gvk, gomock.Any(), gomock.Any(), gomock.Any()).
			Return(nil, fmt.Errorf("creating informer for %v: %w", gvk, factory.ErrCacheReset)),
		cf.EXPECT().CacheFor(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gvk, gomock.Any(), gomock.Any(), gomock.Any()).
			Return(c, nil),
	)

	got, err := s.cacheFor(context.Background(), &types.APIRequest{Request: &http.Request{URL: &url.URL{}}}, oldSchema)
	assert.NoError(t, err)
	assert.Equal(t, c, got)
}
