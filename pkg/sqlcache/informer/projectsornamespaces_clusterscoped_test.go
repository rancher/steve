package informer

import (
	"context"
	"fmt"
	"testing"

	"github.com/rancher/steve/pkg/sqlcache/partition"
	"github.com/rancher/steve/pkg/sqlcache/sqltypes"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

// Cluster-scoped types have no metadata.namespace column, so a
// projectsornamespaces filter must be ignored for them instead of producing a
// SQL error (rancher/rancher#59606).
func TestListByOptionsProjectsOrNamespacesOnClusterScopedType(t *testing.T) {
	ctx := context.Background()
	gvk := corev1.SchemeGroupVersion.WithKind("Pod")

	objA := map[string]any{
		"apiVersion": gvk.Version,
		"kind":       gvk.Kind,
		"metadata": map[string]any{
			"name": "cluster-obj-a",
		},
	}
	objB := map[string]any{
		"apiVersion": gvk.Version,
		"kind":       gvk.Kind,
		"metadata": map[string]any{
			"name": "cluster-obj-b",
		},
	}
	items := makeList(t, objA, objB)

	for _, op := range []sqltypes.Op{sqltypes.In, sqltypes.NotIn} {
		t.Run(fmt.Sprint(op), func(t *testing.T) {
			opts := ListOptionIndexerOptions{
				Fields:       toIndexedFieldsGen([][]string{{"metadata", "name"}}),
				IsNamespaced: false,
			}
			loi, dbPath, err := makeListOptionIndexer(ctx, gvk, opts, false, nil)
			defer cleanTempFiles(dbPath)
			require.NoError(t, err)

			for _, item := range items.Items {
				require.NoError(t, loi.Add(&item))
			}

			lo := sqltypes.ListOptions{
				ProjectsOrNamespaces: sqltypes.OrFilter{
					Filters: []sqltypes.Filter{
						{
							Field:   []string{"metadata", "name"},
							Matches: []string{"local"},
							Op:      op,
						},
						{
							Field:   []string{"metadata", "labels", "field.cattle.io/projectId"},
							Matches: []string{"local"},
							Op:      op,
						},
					},
				},
			}
			list, total, _, _, err := loi.ListByOptions(ctx, &lo, []partition.Partition{{All: true}}, "")
			require.NoError(t, err)
			assert.Equal(t, 2, total)
			assert.Equal(t, items, list)
		})
	}
}
