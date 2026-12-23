package informer

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestExtractNamespaceClassification(t *testing.T) {
	sysAnnotation := func(v string) map[string]string {
		return map[string]string{"management.cattle.io/system-namespace": v}
	}
	sysProject := func(v string) map[string]string {
		return map[string]string{"authz.management.cattle.io/system-project": v}
	}

	tests := []struct {
		name        string
		nsName      string
		annotations map[string]string
		labels      map[string]string
		wantSystem  int64
		wantObscure int64
	}{
		{name: "built-in system namespace", nsName: "kube-system", wantSystem: 1},
		{name: "built-in name is exact match only", nsName: "kube-system-backup"},
		{name: "cattle-*-system pattern", nsName: "cattle-fleet-system", wantSystem: 1},
		{name: "cattle- prefix without -system suffix", nsName: "cattle-test"},
		{name: "-system suffix without cattle- prefix", nsName: "test-system"},
		{name: "system annotation true", nsName: "test1", annotations: sysAnnotation("true"), wantSystem: 1},
		{name: "system annotation false", nsName: "test2", annotations: sysAnnotation("false")},
		{name: "system annotation is case sensitive", nsName: "test3", annotations: sysAnnotation("True")},
		{name: "system project label true", nsName: "test4", labels: sysProject("true"), wantSystem: 1},
		{name: "system project label false", nsName: "test5", labels: sysProject("false")},
		{name: "c- prefix and system", nsName: "c-test1", annotations: sysAnnotation("true"), wantSystem: 1, wantObscure: 1},
		{name: "c- prefix but not system", nsName: "c-test2"},
		{name: "p- prefix and system", nsName: "p-test1", annotations: sysAnnotation("true"), wantSystem: 1, wantObscure: 1},
		{name: "p- prefix but not system", nsName: "p-test2"},
		{name: "user- prefix and system", nsName: "user-test1", labels: sysProject("true"), wantSystem: 1, wantObscure: 1},
		{name: "u- prefix and system", nsName: "u-test1", annotations: sysAnnotation("true"), wantSystem: 1, wantObscure: 1},
		{name: "u- prefix but not system", nsName: "u-test2"},
		{name: "m- prefix and system", nsName: "m-test1", labels: sysProject("true"), wantSystem: 1, wantObscure: 1},
		{name: "local and system", nsName: "local", annotations: sysAnnotation("true"), wantSystem: 1, wantObscure: 1},
		{name: "local-p- prefix and system", nsName: "local-p-abcde", annotations: sysAnnotation("true"), wantSystem: 1, wantObscure: 1},
		{name: "local- custom project prefix and system", nsName: "local-team-a", annotations: sysAnnotation("true"), wantSystem: 1, wantObscure: 1},
		{name: "local- prefix in system project is obscure", nsName: "local-path-storage", labels: sysProject("true"), wantSystem: 1, wantObscure: 1},
		{name: "local- prefix without system is not obscure", nsName: "local-path-storage"},
		{name: "local prefix without hyphen in system project is not obscure", nsName: "localtest", labels: sysProject("true"), wantSystem: 1},
		{name: "obscure prefix only matches at start", nsName: "test-c-ns", annotations: sysAnnotation("true"), wantSystem: 1},
		{name: "local without system classification", nsName: "local"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			obj := &unstructured.Unstructured{Object: map[string]any{}}
			obj.SetName(tt.nsName)
			obj.SetAnnotations(tt.annotations)
			obj.SetLabels(tt.labels)

			gotSystem, err := ExtractNamespaceIsSystem(obj)
			require.NoError(t, err)
			assert.Equal(t, tt.wantSystem, gotSystem)

			gotObscure, err := ExtractNamespaceIsObscure(obj)
			require.NoError(t, err)
			assert.Equal(t, tt.wantObscure, gotObscure)
		})
	}
}
