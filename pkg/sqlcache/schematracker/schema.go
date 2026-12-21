package schematracker

import (
	"errors"
	"maps"
	"slices"

	"github.com/rancher/steve/pkg/attributes"
	"github.com/rancher/steve/pkg/resources/common"
	"github.com/rancher/steve/pkg/schema"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
)

type Resetter interface {
	Reset(k8sschema.GroupVersionKind) error
}

// cacheConfig is what a schema contributes to how its informer is built: the columns, and for CRDs the JSONPath
// expressions that the transform uses to read them. Either changing requires the informer to be reset.
type cacheConfig struct {
	cols  []common.ColumnDefinition
	paths map[string]string
}

func (c cacheConfig) equal(o cacheConfig) bool {
	return slices.Equal(c.cols, o.cols) && maps.Equal(c.paths, o.paths)
}

type SchemaTracker struct {
	knownSchemas map[k8sschema.GroupVersionKind]cacheConfig
	resetter     Resetter
}

func NewSchemaTracker(resetter Resetter) *SchemaTracker {
	return &SchemaTracker{
		knownSchemas: make(map[k8sschema.GroupVersionKind]cacheConfig),
		resetter:     resetter,
	}
}

func (s *SchemaTracker) OnSchemas(schemas *schema.Collection) error {
	knownSchemas := make(map[k8sschema.GroupVersionKind]cacheConfig)

	needsReset := make(map[k8sschema.GroupVersionKind]struct{})

	deletedSchemas := make(map[k8sschema.GroupVersionKind]struct{})
	for gvk := range s.knownSchemas {
		deletedSchemas[gvk] = struct{}{}
	}

	for _, id := range schemas.IDs() {
		theSchema := schemas.Schema(id)
		if theSchema == nil {
			continue
		}

		gvk := attributes.GVK(theSchema)

		cfg := cacheConfig{cols: common.GetColumnDefinitions(theSchema), paths: attributes.CRDJSONPathExpressions(theSchema)}

		knownSchemas[gvk] = cfg

		oldCfg, exists := s.knownSchemas[gvk]
		if exists {
			if !cfg.equal(oldCfg) {
				needsReset[gvk] = struct{}{}
			}
		} else {
			needsReset[gvk] = struct{}{}
		}

		// Schema is still there so it hasn't been deleted
		delete(deletedSchemas, gvk)
	}

	// All deleted schemas must be resetted as well
	for gvk := range deletedSchemas {
		needsReset[gvk] = struct{}{}
	}

	// Reset known schemas
	var retErr error
	for gvk := range needsReset {
		err := s.resetter.Reset(gvk)
		retErr = errors.Join(retErr, err)
	}

	s.knownSchemas = knownSchemas
	return retErr
}
