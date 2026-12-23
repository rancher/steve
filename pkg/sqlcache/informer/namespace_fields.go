package informer

import (
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	// NamespaceIsSystemField is the computed column flagging system namespaces (0 or 1).
	NamespaceIsSystemField = "_isSystem"
	// NamespaceIsObscureField is the computed column flagging obscure namespaces (0 or 1).
	NamespaceIsObscureField = "_isObscure"

	systemNamespaceAnnotation = "management.cattle.io/system-namespace"
	systemProjectLabel        = "authz.management.cattle.io/system-project"
)

// systemNamespaces is the union of the Rancher Dashboard's built-in system namespaces
// (shell/config/system-namespaces.js) and the default value of Rancher's
// `system-namespaces` setting (pkg/settings/setting.go).
var systemNamespaces = map[string]struct{}{
	// Dashboard
	"cattle-dashboards":          {},
	"cattle-global-data":         {},
	"cattle-system":              {},
	"gatekeeper-system":          {},
	"ingress-nginx":              {},
	"kube-node-lease":            {},
	"kube-public":                {},
	"kube-system":                {},
	"linkerd":                    {},
	"security-scan":              {},
	"tekton-pipelines":           {},
	"compliance-operator-system": {},
	"istio-system":               {},
	"k3k-system":                 {},
	"longhorn-system":            {},
	// Rancher (entries not already listed above)
	"cattle-alerting":             {},
	"cattle-logging":              {},
	"cattle-prometheus":           {},
	"cattle-istio":                {},
	"cert-manager":                {},
	"cattle-global-nt":            {},
	"cattle-fleet-system":         {},
	"cattle-fleet-local-system":   {},
	"calico-system":               {},
	"tigera-operator":             {},
	"cattle-impersonation-system": {},
	"rancher-operator-system":     {},
	"cattle-csp-adapter-system":   {},
	"calico-apiserver":            {},
	"cattle-elemental-system":     {},
	"cattle-scc-system":           {},
	"cattle-telemetry-system":     {},
	"cattle-local-user-passwords": {},
	"cattle-tokens":               {},
	"cattle-oidc-codes":           {},
	"cattle-oidc-client-secrets":  {},
	"cattle-turtles-system":       {},
	"cattle-capi-system":          {},
}

// obscureNamespacePrefixes are the prefixes of namespaces dynamically created by Rancher
// (clusters, projects, users, ...). The exact name "local" is also obscure.
var obscureNamespacePrefixes = []string{"c-", "p-", "user-", "u-", "m-", "local-"}

const obscureLocalNamespace = "local"

func isSystemNamespace(obj *unstructured.Unstructured) bool {
	if obj.GetAnnotations()[systemNamespaceAnnotation] == "true" {
		return true
	}
	name := obj.GetName()
	if _, ok := systemNamespaces[name]; ok {
		return true
	}
	if strings.HasPrefix(name, "cattle-") && strings.HasSuffix(name, "-system") {
		return true
	}
	return obj.GetLabels()[systemProjectLabel] == "true"
}

func isObscureNamespace(obj *unstructured.Unstructured) bool {
	if !isSystemNamespace(obj) {
		return false
	}
	name := obj.GetName()
	if name == obscureLocalNamespace {
		return true
	}
	for _, prefix := range obscureNamespacePrefixes {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

func boolToInt64(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// ExtractNamespaceIsSystem returns int64(1) if the namespace is a system namespace, int64(0) otherwise.
func ExtractNamespaceIsSystem(obj *unstructured.Unstructured) (any, error) {
	return boolToInt64(isSystemNamespace(obj)), nil
}

// ExtractNamespaceIsObscure returns int64(1) if the namespace is a system namespace whose name
// matches a Rancher-managed dynamic prefix, int64(0) otherwise.
func ExtractNamespaceIsObscure(obj *unstructured.Unstructured) (any, error) {
	return boolToInt64(isObscureNamespace(obj)), nil
}
