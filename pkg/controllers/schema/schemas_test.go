package schema

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/rancher/apiserver/pkg/types"
	"github.com/rancher/steve/pkg/accesscontrol"
	acfake "github.com/rancher/steve/pkg/accesscontrol/fake"
	"github.com/rancher/steve/pkg/attributes"
	"github.com/rancher/steve/pkg/resources/common"
	schema2 "github.com/rancher/steve/pkg/schema"
	"github.com/rancher/wrangler/v3/pkg/generic/fake"
	wschemas "github.com/rancher/wrangler/v3/pkg/schemas"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	authorizationv1 "k8s.io/api/authorization/v1"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apiserver/pkg/authentication/user"
	fakediscovery "k8s.io/client-go/discovery/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	apiv1 "k8s.io/kube-aggregator/pkg/apis/apiregistration/v1"
)

// requestRecorder records the paths of the requests the column lookup sends.
type requestRecorder struct {
	sync.Mutex
	paths []string
}

func (r *requestRecorder) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.Lock()
	r.paths = append(r.paths, req.URL.Path)
	r.Unlock()
	http.NotFound(w, req)
}

func (r *requestRecorder) Paths() []string {
	r.Lock()
	defer r.Unlock()
	return append([]string(nil), r.paths...)
}

func TestRefreshAllExcludedGroupResources(t *testing.T) {
	const (
		selfClustersPath = "/apis/ext.cattle.io/v1/selfclusters"
		selfProjectsPath = "/apis/ext.cattle.io/v1/selfprojects"
		tokensPath       = "/apis/ext.cattle.io/v1/tokens"

		selfClustersBetaPath = "/apis/ext.cattle.io/v1beta1/selfclusters"
	)
	readVerbs := metav1.Verbs{"get", "list"}
	tokenVerbs := metav1.Verbs{"get", "list", "watch", "create", "delete"}
	discovered := []*metav1.APIResourceList{{
		GroupVersion: "ext.cattle.io/v1",
		APIResources: []metav1.APIResource{
			{Name: "selfclusters", Kind: "SelfCluster", Verbs: readVerbs},
			{Name: "selfprojects", Kind: "SelfProject", Namespaced: true, Verbs: readVerbs},
			{Name: "tokens", Kind: "Token", Verbs: tokenVerbs},
		},
	}}

	tests := []struct {
		name     string
		excluded []schema.GroupResource
		// otherVersions are discovered in addition to ext.cattle.io/v1.
		otherVersions   []*metav1.APIResourceList
		wantSchemas     []string
		wantNoSchemas   []string
		wantPaths       []string
		wantNoPaths     []string
		wantAccessCheck []string
	}{
		{
			name:            "NothingExcluded",
			wantSchemas:     []string{"ext.cattle.io.selfcluster", "ext.cattle.io.selfproject", "ext.cattle.io.token"},
			wantPaths:       []string{selfClustersPath, selfProjectsPath, tokensPath},
			wantAccessCheck: []string{"tokens"},
		},
		{
			name: "ReadTypesExcludedInEveryVersion",
			excluded: []schema.GroupResource{
				{Group: "ext.cattle.io", Resource: "selfclusters"},
				{Group: "ext.cattle.io", Resource: "selfprojects"},
			},
			otherVersions: []*metav1.APIResourceList{{
				GroupVersion: "ext.cattle.io/v1beta1",
				APIResources: []metav1.APIResource{
					{Name: "selfclusters", Kind: "SelfCluster", Verbs: readVerbs},
				},
			}},
			wantSchemas:     []string{"ext.cattle.io.token"},
			wantNoSchemas:   []string{"ext.cattle.io.selfcluster", "ext.cattle.io.selfproject"},
			wantPaths:       []string{tokensPath},
			wantNoPaths:     []string{selfClustersPath, selfProjectsPath, selfClustersBetaPath},
			wantAccessCheck: []string{"tokens"},
		},
		{
			name:          "ListWatchableTypeExcludedBeforeAccessCheck",
			excluded:      []schema.GroupResource{{Group: "ext.cattle.io", Resource: "tokens"}},
			wantSchemas:   []string{"ext.cattle.io.selfcluster", "ext.cattle.io.selfproject"},
			wantNoSchemas: []string{"ext.cattle.io.token"},
			wantPaths:     []string{selfClustersPath, selfProjectsPath},
			wantNoPaths:   []string{tokensPath},
		},
		{
			name:            "OtherGroupSameResourceNotExcluded",
			excluded:        []schema.GroupResource{{Group: "other.cattle.io", Resource: "selfclusters"}},
			wantSchemas:     []string{"ext.cattle.io.selfcluster"},
			wantPaths:       []string{selfClustersPath},
			wantAccessCheck: []string{"tokens"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctrl := gomock.NewController(t)

			recorder := &requestRecorder{}
			server := httptest.NewServer(recorder)
			defer server.Close()
			cols, err := common.NewDynamicColumns(&rest.Config{Host: server.URL})
			require.NoError(t, err)

			crds := fake.NewMockNonNamespacedClientInterface[*apiextv1.CustomResourceDefinition, *apiextv1.CustomResourceDefinitionList](ctrl)
			crds.EXPECT().List(gomock.Any()).Return(&apiextv1.CustomResourceDefinitionList{}, nil).AnyTimes()
			apiServices := fake.NewMockNonNamespacedCacheInterface[*apiv1.APIService](ctrl)
			apiServices.EXPECT().List(gomock.Any()).Return(nil, nil).AnyTimes()

			var accessChecks []string
			clientset := k8sfake.NewClientset()
			clientset.PrependReactor("create", "selfsubjectaccessreviews",
				func(action k8stesting.Action) (bool, runtime.Object, error) {
					review := action.(k8stesting.CreateAction).GetObject().(*authorizationv1.SelfSubjectAccessReview)
					accessChecks = append(accessChecks, review.Spec.ResourceAttributes.Resource)
					review.Status.Allowed = true
					return true, review, nil
				})

			asl := acfake.NewMockAccessSetLookup(ctrl)
			asl.EXPECT().AccessFor(gomock.Any()).Return(adminAccessSet()).AnyTimes()
			collection := schema2.NewCollection(ctx, types.EmptyAPISchemas(), asl)

			h := &handler{
				ctx:             ctx,
				cols:            cols,
				client:          &fakediscovery.FakeDiscovery{Fake: &k8stesting.Fake{Resources: append(discovered, test.otherVersions...)}},
				schemas:         collection,
				crdClient:       crds,
				apiServiceCache: apiServices,
				ssar:            clientset.AuthorizationV1().SelfSubjectAccessReviews(),
				excluded:        sets.New(test.excluded...),
				toSync:          1,
			}
			require.NoError(t, h.refreshAll(ctx))

			userSchemas, err := collection.Schemas(&user.DefaultInfo{Name: "admin"})
			require.NoError(t, err)
			for _, id := range test.wantSchemas {
				assert.NotNil(t, collection.Schema(id), "collection is missing %s", id)
				assert.NotNil(t, userSchemas.LookupSchema(id), "user schemas are missing %s", id)
			}
			for _, id := range test.wantNoSchemas {
				assert.Nil(t, collection.Schema(id), "collection has %s", id)
				assert.Nil(t, userSchemas.LookupSchema(id), "user schemas have %s", id)
			}
			excluded := sets.New(test.excluded...)
			for id, s := range userSchemas.Schemas {
				assert.False(t, excluded.Has(attributes.GR(s)), "user schemas have %s of version %s", id,
					attributes.GVR(s).Version)
			}

			paths := recorder.Paths()
			for _, path := range test.wantPaths {
				assert.Contains(t, paths, path)
			}
			for _, path := range test.wantNoPaths {
				assert.NotContains(t, paths, path)
			}
			assert.ElementsMatch(t, test.wantAccessCheck, accessChecks)
		})
	}
}

func adminAccessSet() *accesscontrol.AccessSet {
	as := &accesscontrol.AccessSet{ID: "admin"}
	as.Add("*", schema.GroupResource{Group: "*", Resource: "*"},
		accesscontrol.Access{Namespace: accesscontrol.All, ResourceName: accesscontrol.All})
	return as
}
func crdSchema(expected map[string]string, tableCols ...string) *types.APISchema {
	s := &types.APISchema{Schema: &wschemas.Schema{}}
	attributes.MarkCRD(s)
	attributes.SetCRDJSONPathParsers(s, expected)
	if tableCols != nil {
		var cols []common.ColumnDefinition
		for _, name := range tableCols {
			cols = append(cols, common.ColumnDefinition{TableColumnDefinition: metav1.TableColumnDefinition{Name: name}})
		}
		attributes.SetColumns(s, cols)
	}
	return s
}

func nonCRDSchema() *types.APISchema {
	s := &types.APISchema{Schema: &wschemas.Schema{}}
	attributes.SetColumns(s, []common.ColumnDefinition{{TableColumnDefinition: metav1.TableColumnDefinition{Name: "Name"}}})
	return s
}

func TestStaleColumns(t *testing.T) {
	tests := []struct {
		name    string
		schemas map[string]*types.APISchema
		want    bool
	}{
		{
			name: "table still has default columns after CRD gained a printer column",
			schemas: map[string]*types.APISchema{
				"a": crdSchema(map[string]string{"Name": "{.metadata.name}", "Foo": "{.foo}"}, "Name", "Age"),
			},
			want: true,
		},
		{
			name: "table has new columns after CRD dropped them",
			schemas: map[string]*types.APISchema{
				"a": crdSchema(map[string]string{"Name": "{.metadata.name}", "Age": "{.metadata.creationTimestamp}"}, "Name", "Foo"),
			},
			want: true,
		},
		{
			name: "columns match",
			schemas: map[string]*types.APISchema{
				"a": crdSchema(map[string]string{"Name": "{.metadata.name}", "Foo": "{.foo}"}, "Name", "Foo"),
			},
			want: false,
		},
		{
			name: "printer column named like the default Name column",
			schemas: map[string]*types.APISchema{
				"a": crdSchema(map[string]string{"Name": "{.spec.name}"}, "Name", "Name"),
			},
			want: false,
		},
		{
			name: "table columns unavailable",
			schemas: map[string]*types.APISchema{
				"a": crdSchema(map[string]string{"Name": "{.metadata.name}", "Foo": "{.foo}"}),
			},
			want: false,
		},
		{
			name: "non-CRD schema ignored",
			schemas: map[string]*types.APISchema{
				"a": nonCRDSchema(),
			},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, staleColumns(tt.schemas))
		})
	}
}

func TestShouldRequeueStale(t *testing.T) {
	stale := map[string]*types.APISchema{
		"a": crdSchema(map[string]string{"Name": "{.metadata.name}", "Foo": "{.foo}"}, "Name", "Age"),
	}
	fresh := map[string]*types.APISchema{
		"a": crdSchema(map[string]string{"Name": "{.metadata.name}", "Foo": "{.foo}"}, "Name", "Foo"),
	}

	t.Run("permanently stale columns are re-queued a bounded number of times", func(t *testing.T) {
		h := &handler{}
		requeues := 0
		for i := 0; i < maxStaleColumnRetries; i++ {
			if h.shouldRequeueStale(stale) {
				requeues++
			}
		}
		assert.Equal(t, maxStaleColumnRetries, requeues)

		// The cap is hit: stop re-queueing and reset, so the next refresh event starts a fresh sequence.
		assert.False(t, h.shouldRequeueStale(stale))
		assert.Equal(t, 0, h.staleRetries)
		assert.True(t, h.shouldRequeueStale(stale))
	})

	t.Run("columns catching up stops re-queueing and resets the count", func(t *testing.T) {
		h := &handler{}
		assert.True(t, h.shouldRequeueStale(stale))
		assert.True(t, h.shouldRequeueStale(stale))
		assert.Equal(t, 2, h.staleRetries)

		assert.False(t, h.shouldRequeueStale(fresh))
		assert.Equal(t, 0, h.staleRetries)
	})

	t.Run("matching columns are never re-queued", func(t *testing.T) {
		h := &handler{}
		assert.False(t, h.shouldRequeueStale(fresh))
		assert.Equal(t, 0, h.staleRetries)
	})
}
