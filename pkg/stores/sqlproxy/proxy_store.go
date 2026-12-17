// Package sqlproxy implements the proxy store, which is responsible for either interfacing directly with the Kubernetes API,
// or in the case of List, interfacing with an on-disk cache of items in the Kubernetes API.
package sqlproxy

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/pkg/errors"
	"github.com/rancher/apiserver/pkg/apierror"
	"github.com/rancher/apiserver/pkg/types"
	"github.com/rancher/steve/pkg/accesscontrol"
	"github.com/rancher/steve/pkg/sqlcache/informer"
	"github.com/rancher/steve/pkg/sqlcache/informer/factory"
	"github.com/rancher/steve/pkg/sqlcache/partition"
	"github.com/rancher/steve/pkg/sqlcache/sqltypes"
	"github.com/rancher/steve/pkg/stores/queryhelper"
	"github.com/rancher/wrangler/v3/pkg/data"
	"github.com/rancher/wrangler/v3/pkg/kv"
	"github.com/rancher/wrangler/v3/pkg/schemas"
	"github.com/rancher/wrangler/v3/pkg/schemas/validation"
	"github.com/rancher/wrangler/v3/pkg/summary"
	"github.com/sirupsen/logrus"
	"golang.org/x/sync/errgroup"

	"github.com/rancher/steve/pkg/attributes"
	"github.com/rancher/steve/pkg/client"
	controllerschema "github.com/rancher/steve/pkg/controllers/schema"
	"github.com/rancher/steve/pkg/resources/common"
	"github.com/rancher/steve/pkg/resources/ownership"
	"github.com/rancher/steve/pkg/resources/virtual"
	virtualCommon "github.com/rancher/steve/pkg/resources/virtual/common"
	"github.com/rancher/steve/pkg/schema/converter"
	metricsStore "github.com/rancher/steve/pkg/stores/metrics"
	"github.com/rancher/steve/pkg/stores/sqlpartition/listprocessor"
	"github.com/rancher/steve/pkg/stores/sqlproxy/tablelistconvert"
	"github.com/rancher/steve/pkg/watchlist"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	apitypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/jsonpath"
)

const (
	watchTimeoutEnv            = "CATTLE_WATCH_TIMEOUT_SECONDS"
	errNamespaceRequired       = "metadata.namespace or apiOp.namespace are required"
	errResourceVersionRequired = "metadata.resourceVersion is required for update"
)

var (
	paramScheme = runtime.NewScheme()
	paramCodec  = runtime.NewParameterCodec(paramScheme)
	// TypeSpecificIndexedFields maps GVK keys to their indexed fields.
	// The inner map key is the UI field identifier (what the UI sends for sorting/filtering).
	// The IndexedField.ColumnName() returns the SQL column name (currently always matches the key).
	// Please keep the gvkKey entries in alphabetical order, on a field-by-field basis
	TypeSpecificIndexedFields = map[string]map[string]informer.IndexedField{
		gvkKey("", "v1", "Event"): {
			"_type":               &informer.JSONPathField{Path: []string{"_type"}},
			"involvedObject.kind": &informer.JSONPathField{Path: []string{"involvedObject", "kind"}},
			"involvedObject.uid":  &informer.JSONPathField{Path: []string{"involvedObject", "uid"}},
			"message":             &informer.JSONPathField{Path: []string{"message"}},
			"reason":              &informer.JSONPathField{Path: []string{"reason"}},
		},
		gvkKey("", "v1", "Namespace"): {
			"spec.displayName": &informer.JSONPathField{Path: []string{"spec", "displayName"}},
		},
		gvkKey("", "v1", "Node"): {
			"spec.taints.key":                 &informer.JSONPathField{Path: []string{"spec", "taints", "key"}},
			"status.addresses.type":           &informer.JSONPathField{Path: []string{"status", "addresses", "type"}},
			"status.nodeInfo.kubeletVersion":  &informer.JSONPathField{Path: []string{"status", "nodeInfo", "kubeletVersion"}},
			"status.nodeInfo.operatingSystem": &informer.JSONPathField{Path: []string{"status", "nodeInfo", "operatingSystem"}},
		},
		gvkKey("", "v1", "PersistentVolume"): {
			"status.reason":                      &informer.JSONPathField{Path: []string{"status", "reason"}},
			"spec.persistentVolumeReclaimPolicy": &informer.JSONPathField{Path: []string{"spec", "persistentVolumeReclaimPolicy"}},
		},
		gvkKey("", "v1", "PersistentVolumeClaim"): {
			"spec.volumeName": &informer.JSONPathField{Path: []string{"spec", "volumeName"}},
		},
		gvkKey("", "v1", "Pod"): {
			// TODO: Move these to commonIndexFields if GVKs other than jobs & pods need them
			"metadata.state.error":         &informer.JSONPathField{Path: []string{"metadata", "state", "error"}},
			"metadata.state.message":       &informer.JSONPathField{Path: []string{"metadata", "state", "message"}},
			"metadata.state.transitioning": &informer.JSONPathField{Path: []string{"metadata", "state", "transitioning"}},
			"spec.containers.image":        &informer.JSONPathField{Path: []string{"spec", "containers", "image"}},
			"spec.nodeName":                &informer.JSONPathField{Path: []string{"spec", "nodeName"}},
			"status.podIP":                 &informer.JSONPathField{Path: []string{"status", "podIP"}},
			// Restart count - UI field ID "metadata.fields[3]" or "metadata.fields[3][0]"
			"metadata.fields[3]": &informer.ComputedField{
				Name:         "metadata.fields[3]_0",
				Type:         "INTEGER",
				GetValueFunc: informer.ExtractPodRestartCount,
			},
			"metadata.fields[3][0]": &informer.ComputedField{
				Name:         "metadata.fields[3]_0",
				Type:         "INTEGER",
				GetValueFunc: informer.ExtractPodRestartCount,
			},
			// Restart timestamp - UI field ID "metadata.fields[3][1]"
			"metadata.fields[3][1]": &informer.ComputedField{
				Name:         "metadata.fields[3]_1",
				Type:         "INTEGER",
				GetValueFunc: informer.ExtractPodRestartTimestamp,
				IsTimestamp:  true,
			},
		},
		gvkKey("", "v1", "ReplicationController"): {
			"spec.template.spec.containers.image": &informer.JSONPathField{Path: []string{"spec", "template", "spec", "containers", "image"}},
		},
		gvkKey("", "v1", "Secret"): {
			"_type": &informer.JSONPathField{Path: []string{"_type"}},
			"metadata.annotations[management.cattle.io/project-scoped-secret-copy]": &informer.JSONPathField{Path: []string{"metadata", "annotations", "management.cattle.io/project-scoped-secret-copy"}},
			"spec.clusterName": &informer.JSONPathField{Path: []string{"spec", "clusterName"}},
			"spec.displayName": &informer.JSONPathField{Path: []string{"spec", "displayName"}},
		},
		gvkKey("acme.cert-manager.io", "v1", "Challenge"): {
			"spec.type":        &informer.JSONPathField{Path: []string{"spec", "type"}},
			"status.presented": &informer.JSONPathField{Path: []string{"status", "presented"}},
		},
		gvkKey("", "v1", "Service"): {
			"spec.clusterIP": &informer.JSONPathField{Path: []string{"spec", "clusterIP"}},
			"spec.type":      &informer.JSONPathField{Path: []string{"spec", "type"}},
		},
		gvkKey("apiextensions.k8s.io", "v1", "CustomResourceDefinition"): {
			"spec.group":          &informer.JSONPathField{Path: []string{"spec", "group"}},
			"spec.names.singular": &informer.JSONPathField{Path: []string{"spec", "names", "singular"}},
		},
		gvkKey("apps", "v1", "DaemonSet"): {
			"metadata.annotations[field.cattle.io/publicEndpoints]": &informer.JSONPathField{Path: []string{"metadata", "annotations", "field.cattle.io/publicEndpoints"}},
			"spec.template.spec.containers.image":                   &informer.JSONPathField{Path: []string{"spec", "template", "spec", "containers", "image"}},
		},
		gvkKey("apps", "v1", "Deployment"): {
			"metadata.annotations[field.cattle.io/publicEndpoints]": &informer.JSONPathField{Path: []string{"metadata", "annotations", "field.cattle.io/publicEndpoints"}},
			"spec.template.spec.containers.image":                   &informer.JSONPathField{Path: []string{"spec", "template", "spec", "containers", "image"}},
		},
		gvkKey("apps", "v1", "ReplicaSet"): {
			"spec.template.spec.containers.image": &informer.JSONPathField{Path: []string{"spec", "template", "spec", "containers", "image"}},
		},
		gvkKey("apps", "v1", "StatefulSet"): {
			"metadata.annotations[field.cattle.io/publicEndpoints]": &informer.JSONPathField{Path: []string{"metadata", "annotations", "field.cattle.io/publicEndpoints"}},
			"spec.template.spec.containers.image":                   &informer.JSONPathField{Path: []string{"spec", "template", "spec", "containers", "image"}},
		},
		gvkKey("autoscaling", "v2", "HorizontalPodAutoscaler"): {
			"spec.scaleTargetRef.name": &informer.JSONPathField{Path: []string{"spec", "scaleTargetRef", "name"}},
			"spec.minReplicas":         &informer.JSONPathField{Path: []string{"spec", "minReplicas"}},
			"spec.maxReplicas":         &informer.JSONPathField{Path: []string{"spec", "maxReplicas"}},
			"status.currentReplicas":   &informer.JSONPathField{Path: []string{"status", "currentReplicas"}},
		},
		gvkKey("batch", "v1", "CronJob"): {
			"metadata.annotations[field.cattle.io/publicEndpoints]": &informer.JSONPathField{Path: []string{"metadata", "annotations", "field.cattle.io/publicEndpoints"}},
			"spec.jobTemplate.spec.template.spec.containers.image":  &informer.JSONPathField{Path: []string{"spec", "jobTemplate", "spec", "template", "spec", "containers", "image"}},
			"status.lastScheduleTime":                               &informer.JSONPathField{Path: []string{"status", "lastScheduleTime"}},
			"status.lastSuccessfulTime":                             &informer.JSONPathField{Path: []string{"status", "lastSuccessfulTime"}},
		},
		gvkKey("batch", "v1", "Job"): {
			// TODO: Move these to commonIndexFields if GVKs other than jobs & pods need them
			"metadata.annotations[field.cattle.io/publicEndpoints]": &informer.JSONPathField{Path: []string{"metadata", "annotations", "field.cattle.io/publicEndpoints"}},
			"metadata.state.error":                &informer.JSONPathField{Path: []string{"metadata", "state", "error"}},
			"metadata.state.message":              &informer.JSONPathField{Path: []string{"metadata", "state", "message"}},
			"metadata.state.transitioning":        &informer.JSONPathField{Path: []string{"metadata", "state", "transitioning"}},
			"spec.template.spec.containers.image": &informer.JSONPathField{Path: []string{"spec", "template", "spec", "containers", "image"}},
		},
		gvkKey("catalog.cattle.io", "v1", "App"): {
			"spec.chart.metadata.name": &informer.JSONPathField{Path: []string{"spec", "chart", "metadata", "name"}},
		},
		gvkKey("catalog.cattle.io", "v1", "ClusterRepo"): {
			"metadata.annotations[clusterrepo.cattle.io/hidden]": &informer.JSONPathField{Path: []string{"metadata", "annotations", "clusterrepo.cattle.io/hidden"}},
			"spec.gitBranch": &informer.JSONPathField{Path: []string{"spec", "gitBranch"}},
			"spec.gitRepo":   &informer.JSONPathField{Path: []string{"spec", "gitRepo"}},
		},
		gvkKey("catalog.cattle.io", "v1", "Operation"): {
			"status.action":      &informer.JSONPathField{Path: []string{"status", "action"}},
			"status.namespace":   &informer.JSONPathField{Path: []string{"status", "namespace"}},
			"status.releaseName": &informer.JSONPathField{Path: []string{"status", "releaseName"}},
		},
		gvkKey("cert-manager.io", "v1", "Certificate"): {
			"status.notAfter":    &informer.JSONPathField{Path: []string{"status", "notAfter"}},
			"status.renewalTime": &informer.JSONPathField{Path: []string{"status", "renewalTime"}},
			"spec.dnsNames":      &informer.JSONPathField{Path: []string{"spec", "dnsNames"}},
		},
		gvkKey("cluster.x-k8s.io", "v1beta1", "Machine"): {
			"spec.clusterName": &informer.JSONPathField{Path: []string{"spec", "clusterName"}},
		},
		gvkKey("cluster.x-k8s.io", "v1beta1", "MachineDeployment"): {
			"spec.clusterName": &informer.JSONPathField{Path: []string{"spec", "clusterName"}},
		},
		gvkKey("cluster.x-k8s.io", "v1beta2", "Machine"): {
			"spec.clusterName": &informer.JSONPathField{Path: []string{"spec", "clusterName"}},
		},
		gvkKey("cluster.x-k8s.io", "v1beta2", "MachineDeployment"): {
			"spec.clusterName": &informer.JSONPathField{Path: []string{"spec", "clusterName"}},
		},
		gvkKey("management.cattle.io", "v3", "Cluster"): {
			"spec.fleetWorkspaceName":       &informer.JSONPathField{Path: []string{"spec", "fleetWorkspaceName"}},
			"spec.internal":                 &informer.JSONPathField{Path: []string{"spec", "internal"}},
			"spec.displayName":              &informer.JSONPathField{Path: []string{"spec", "displayName"}},
			"status.allocatable.cpu":        &informer.JSONPathField{Type: "", Path: []string{"status", "allocatable", "cpu"}},
			"status.allocatable.cpuRaw":     &informer.JSONPathField{Type: "REAL", Path: []string{"status", "allocatable", "cpuRaw"}},
			"status.allocatable.memory":     &informer.JSONPathField{Type: "", Path: []string{"status", "allocatable", "memory"}},
			"status.allocatable.memoryRaw":  &informer.JSONPathField{Type: "REAL", Path: []string{"status", "allocatable", "memoryRaw"}},
			"status.allocatable.pods":       &informer.JSONPathField{Type: "INT", Path: []string{"status", "allocatable", "pods"}},
			"status.driver":                 &informer.JSONPathField{Path: []string{"status", "driver"}},
			"status.info.kubernetesVersion": &informer.JSONPathField{Path: []string{"status", "info", "kubernetesVersion"}},
			"status.info.machineProvider":   &informer.JSONPathField{Path: []string{"status", "info", "machineProvider"}},
			"status.info.nodeCount":         &informer.JSONPathField{Type: "INT", Path: []string{"status", "info", "nodeCount"}},
			"status.requested.cpu":          &informer.JSONPathField{Type: "", Path: []string{"status", "requested", "cpu"}},
			"status.requested.cpuRaw":       &informer.JSONPathField{Type: "REAL", Path: []string{"status", "requested", "cpuRaw"}},
			"status.requested.memory":       &informer.JSONPathField{Type: "", Path: []string{"status", "requested", "memory"}},
			"status.requested.memoryRaw":    &informer.JSONPathField{Type: "REAL", Path: []string{"status", "requested", "memoryRaw"}},
			"status.requested.pods":         &informer.JSONPathField{Type: "INT", Path: []string{"status", "requested", "pods"}},
			"status.connected":              &informer.JSONPathField{Path: []string{"status", "connected"}},
			"status.provider":               &informer.JSONPathField{Path: []string{"status", "provider"}},
		},
		gvkKey("management.cattle.io", "v3", "ClusterRoleTemplateBinding"): {
			"clusterName":       &informer.JSONPathField{Path: []string{"clusterName"}},
			"userName":          &informer.JSONPathField{Path: []string{"userName"}},
			"userPrincipalName": &informer.JSONPathField{Path: []string{"userPrincipalName"}},
		},
		gvkKey("management.cattle.io", "v3", "GlobalRoleBinding"): {
			"userName":          &informer.JSONPathField{Path: []string{"userName"}},
			"userPrincipalName": &informer.JSONPathField{Path: []string{"userPrincipalName"}},
		},
		gvkKey("management.cattle.io", "v3", "Node"): {
			"status.nodeName": &informer.JSONPathField{Path: []string{"status", "nodeName"}},
		},
		gvkKey("management.cattle.io", "v3", "NodePool"): {
			"spec.clusterName": &informer.JSONPathField{Path: []string{"spec", "clusterName"}},
		},
		gvkKey("management.cattle.io", "v3", "NodeTemplate"): {
			"spec.clusterName": &informer.JSONPathField{Path: []string{"spec", "clusterName"}},
		},
		gvkKey("management.cattle.io", "v3", "Project"): {
			"spec.clusterName": &informer.JSONPathField{Path: []string{"spec", "clusterName"}},
			"spec.displayName": &informer.JSONPathField{Path: []string{"spec", "displayName"}},
		},
		gvkKey("management.cattle.io", "v3", "ProjectRoleTemplateBinding"): {
			"userName":          &informer.JSONPathField{Path: []string{"userName"}},
			"userPrincipalName": &informer.JSONPathField{Path: []string{"userPrincipalName"}},
		},
		gvkKey("management.cattle.io", "v3", "RoleTemplate"): {
			"context": &informer.JSONPathField{Path: []string{"context"}},
		},
		gvkKey("management.cattle.io", "v3", "User"): {
			"principalIds": &informer.JSONPathField{Path: []string{"principalIds"}},
		},
		gvkKey("networking.k8s.io", "v1", "Ingress"): {
			"spec.rules.host":       &informer.JSONPathField{Path: []string{"spec", "rules", "host"}},
			"spec.ingressClassName": &informer.JSONPathField{Path: []string{"spec", "ingressClassName"}},
		},
		gvkKey("provisioning.cattle.io", "v1", "Cluster"): {
			"metadata.annotations[provisioning.cattle.io/management-cluster-display-name]": &informer.JSONPathField{Path: []string{"metadata", "annotations", "provisioning.cattle.io/management-cluster-display-name"}},
			"status.allocatable.cpu":       &informer.JSONPathField{Path: []string{"status", "allocatable", "cpu"}},
			"status.allocatable.cpuRaw":    &informer.JSONPathField{Type: "REAL", Path: []string{"status", "allocatable", "cpuRaw"}},
			"status.allocatable.memory":    &informer.JSONPathField{Path: []string{"status", "allocatable", "memory"}},
			"status.allocatable.memoryRaw": &informer.JSONPathField{Type: "REAL", Path: []string{"status", "allocatable", "memoryRaw"}},
			"status.allocatable.pods":      &informer.JSONPathField{Type: "INT", Path: []string{"status", "allocatable", "pods"}},
			"status.clusterName":           &informer.JSONPathField{Path: []string{"status", "clusterName"}},
			"status.provider":              &informer.JSONPathField{Path: []string{"status", "provider"}},
			"status.requested.cpu":         &informer.JSONPathField{Path: []string{"status", "requested", "cpu"}},
			"status.requested.cpuRaw":      &informer.JSONPathField{Type: "REAL", Path: []string{"status", "requested", "cpuRaw"}},
			"status.requested.memory":      &informer.JSONPathField{Path: []string{"status", "requested", "memory"}},
			"status.requested.memoryRaw":   &informer.JSONPathField{Type: "REAL", Path: []string{"status", "requested", "memoryRaw"}},
			"status.requested.pods":        &informer.JSONPathField{Type: "INT", Path: []string{"status", "requested", "pods"}},
		},
		gvkKey("rke.cattle.io", "v1", "ETCDSnapshot"): {
			"snapshotFile.createdAt": &informer.JSONPathField{Path: []string{"snapshotFile", "createdAt"}},
			"spec.clusterName":       &informer.JSONPathField{Path: []string{"spec", "clusterName"}},
		},
		gvkKey("storage.k8s.io", "v1", "StorageClass"): {
			"provisioner": &informer.JSONPathField{Path: []string{"provisioner"}},
			"metadata.annotations[storageclass.kubernetes.io/is-default-class]": &informer.JSONPathField{Path: []string{"metadata", "annotations", "storageclass.kubernetes.io/is-default-class"}},
		},
	}
	commonIndexFields = map[string]informer.IndexedField{
		"id":                  &informer.JSONPathField{Path: []string{"id"}},
		"metadata.state.name": &informer.JSONPathField{Path: []string{"metadata", "state", "name"}},
		"metadata.annotations[field.cattle.io/description]": &informer.JSONPathField{Path: []string{"metadata", "annotations", "field.cattle.io/description"}},
	}
	namespaceGVK             = k8sschema.GroupVersionKind{Group: "", Version: "v1", Kind: "Namespace"}
	mcioProjectGvk           = k8sschema.GroupVersionKind{Group: "management.cattle.io", Version: "v3", Kind: "Project"}
	pcioClusterGvk           = k8sschema.GroupVersionKind{Group: "provisioning.cattle.io", Version: "v1", Kind: "Cluster"}
	namespaceProjectLabelDep = sqltypes.MustNewExternalLabelDependency(sqltypes.ExternalLabelDependency{
		SourceGVK: gvkKey("", "v1", "Namespace"),
		TargetGVK: gvkKey("management.cattle.io", "v3", "Project"),
		SourceLabelTargetField: map[string]string{
			"field.cattle.io/projectId": "metadata.name",
		},
		TargetFinalFieldName: "spec.displayName",
	})
	namespaceUpdates = sqltypes.ExternalGVKUpdates{
		AffectedGVK:               namespaceGVK,
		ExternalDependencies:      nil,
		ExternalLabelDependencies: []sqltypes.ExternalLabelDependency{namespaceProjectLabelDep},
	}

	secretGVK                    = k8sschema.GroupVersionKind{Group: "", Version: "v1", Kind: "Secret"}
	secretProjectLabelDisplayDep = sqltypes.MustNewExternalLabelDependency(sqltypes.ExternalLabelDependency{
		SourceGVK: gvkKey("", "v1", "Secret"),
		TargetGVK: gvkKey("management.cattle.io", "v3", "Project"),
		SourceLabelTargetField: map[string]string{
			"management.cattle.io/project-scoped-secret":         "metadata.name",
			"management.cattle.io/project-scoped-secret-cluster": "spec.clusterName",
		},
		TargetFinalFieldName: "spec.displayName",
	})
	secretProjectLabelClusterDep = sqltypes.MustNewExternalLabelDependency(sqltypes.ExternalLabelDependency{
		SourceGVK: gvkKey("", "v1", "Secret"),
		TargetGVK: gvkKey("management.cattle.io", "v3", "Project"),
		SourceLabelTargetField: map[string]string{
			"management.cattle.io/project-scoped-secret":         "metadata.name",
			"management.cattle.io/project-scoped-secret-cluster": "spec.clusterName",
		},
		TargetFinalFieldName: "spec.clusterName",
	})
	secretUpdates = sqltypes.ExternalGVKUpdates{
		AffectedGVK:               secretGVK,
		ExternalDependencies:      nil,
		ExternalLabelDependencies: []sqltypes.ExternalLabelDependency{secretProjectLabelDisplayDep, secretProjectLabelClusterDep},
	}

	mcioProjectExternalUpdates = sqltypes.ExternalGVKUpdates{
		AffectedGVK:          mcioProjectGvk,
		ExternalDependencies: nil,
		ExternalLabelDependencies: []sqltypes.ExternalLabelDependency{
			namespaceProjectLabelDep,
			secretProjectLabelDisplayDep,
			secretProjectLabelClusterDep,
		},
	}

	// Now sort provisioned.cattle.io.clusters based on their associated mgmt.cattle.io spec values
	// We might need to pull in the `memoryRaw` fields as well
	// Remember to index these fields in the database.
	provisionedClusterDependencies = func() []sqltypes.ExternalDependency {
		fields := []string{
			"status.allocatable.cpu",
			"status.allocatable.cpuRaw",
			"status.allocatable.memory",
			"status.allocatable.memoryRaw",
			"status.allocatable.pods",
			"status.requested.cpu",
			"status.requested.cpuRaw",
			"status.requested.memory",
			"status.requested.memoryRaw",
			"status.requested.pods",
		}
		x := make([]sqltypes.ExternalDependency, len(fields))
		for i, field := range fields {
			x[i] = sqltypes.ExternalDependency{
				SourceGVK:            gvkKey("provisioning.cattle.io", "v1", "Cluster"),
				SourceFieldName:      "status.clusterName",
				TargetGVK:            gvkKey("management.cattle.io", "v3", "Cluster"),
				TargetKeyFieldName:   "id",
				TargetFinalFieldName: field,
			}
		}
		return x
	}()
	pcioClusterUpdates = sqltypes.ExternalGVKUpdates{
		AffectedGVK:               pcioClusterGvk,
		ExternalDependencies:      provisionedClusterDependencies,
		ExternalLabelDependencies: nil,
	}

	externalGVKDependencies = sqltypes.ExternalGVKDependency{
		mcioProjectGvk: &mcioProjectExternalUpdates,
		pcioClusterGvk: &pcioClusterUpdates,
		secretGVK:      &secretUpdates,
	}

	selfGVKDependencies = sqltypes.ExternalGVKDependency{
		// When a namespace is updated, we need to pull in changes from mcio into the namespaces table
		namespaceGVK:   &namespaceUpdates,
		pcioClusterGvk: &pcioClusterUpdates,
		secretGVK:      &secretUpdates,
	}
)

func init() {
	metav1.AddToGroupVersion(paramScheme, metav1.SchemeGroupVersion)
}

type SchemaColumnSetter interface {
	SetColumns(ctx context.Context, schema *types.APISchema) error
}

type SchemaCollection interface {
	Schema(id string) *types.APISchema
	ByGVK(gvk k8sschema.GroupVersionKind) string
}

type Cache interface {
	// AugmentList takes a list of resources, and for some of them,
	// adds related data to each item in the list
	AugmentList(ctx context.Context, list *unstructured.UnstructuredList, childGVK k8sschema.GroupVersionKind, childSchemaName string, useSelectors bool, accessList accesscontrol.AccessListByVerb) error

	// ListByOptions returns objects according to the specified list options and partitions.
	// Specifically:
	//   - an unstructured list of resources belonging to any of the specified partitions
	//   - the total number of resources (returned list might be a subset depending on pagination options in lo)
	//   - a summary object, containing the possible values for each field specified in a summary= subquery
	//   - a continue token, if there are more pages after the returned one
	//   - an error instead of all of the above if anything went wrong
	ListByOptions(ctx context.Context, lo *sqltypes.ListOptions, partitions []partition.Partition, namespace string) (*unstructured.UnstructuredList, int, *types.APISummary, string, error)
}

// WarningBuffer holds warnings that may be returned from the kubernetes api
type WarningBuffer []types.Warning

// HandleWarningHeader takes the components of a kubernetes warning header and stores them
func (w *WarningBuffer) HandleWarningHeader(code int, agent string, text string) {
	*w = append(*w, types.Warning{
		Code:  code,
		Agent: agent,
		Text:  text,
	})
}

// RelationshipNotifier is an interface for handling wrangler summary.Relationship events.
type RelationshipNotifier interface {
	OnInboundRelationshipChange(ctx context.Context, schema *types.APISchema, namespace string) <-chan *summary.Relationship
}

type TransformBuilder interface {
	GetTransformFunc(gvk k8sschema.GroupVersionKind, colDefs []common.ColumnDefinition, isCRD bool, jsonPaths map[string]*jsonpath.JSONPath) cache.TransformFunc
}

type Store struct {
	ctx              context.Context
	clientGetter     client.ClientGetter
	notifier         RelationshipNotifier
	cacheFactory     CacheFactory
	cfInitializer    CacheFactoryInitializer
	namespaceCache   *factory.Cache
	lock             sync.Mutex
	columnSetter     SchemaColumnSetter
	transformBuilder TransformBuilder
	schemas          SchemaCollection

	watchers *Watchers
}

type CacheFactoryInitializer func() (CacheFactory, error)

type CacheFactory interface {
	CacheFor(ctx context.Context, fields map[string]informer.IndexedField, externalUpdateInfo *sqltypes.ExternalGVKUpdates, selfUpdateInfo *sqltypes.ExternalGVKUpdates, transform cache.TransformFunc, client dynamic.ResourceInterface, gvk k8sschema.GroupVersionKind, namespaced bool, watchable bool, disableWatchList bool) (*factory.Cache, error)
	DoneWithCache(*factory.Cache)
	Stop(gvk k8sschema.GroupVersionKind) error
}

// NewProxyStore returns a Store implemented directly on top of kubernetes.
func NewProxyStore(ctx context.Context, c SchemaColumnSetter, clientGetter client.ClientGetter, notifier RelationshipNotifier, scache virtualCommon.SummaryCache, schemas SchemaCollection, factory CacheFactory, needToInitNamespaceCache bool) (*Store, error) {
	store := &Store{
		ctx:              ctx,
		clientGetter:     clientGetter,
		notifier:         notifier,
		columnSetter:     c,
		transformBuilder: virtual.NewTransformBuilder(scache),
		schemas:          schemas,
		watchers:         newWatchers(),
	}

	if factory == nil {
		var err error
		factory, err = defaultInitializeCacheFactory()
		if err != nil {
			return nil, err
		}
	}

	store.cacheFactory = factory
	if needToInitNamespaceCache {
		if err := store.initializeNamespaceCache(); err != nil {
			logrus.Infof("failed to warm up namespace informer for proxy store in steve, will try again on next ns request")
		}
	}
	return store, nil
}

// Reset locks the store, resets the underlying cache factory, and warm the namespace cache.
func (s *Store) Reset(gvk k8sschema.GroupVersionKind) error {
	s.lock.Lock()
	defer s.lock.Unlock()
	if s.namespaceCache != nil && gvk == namespaceGVK {
		s.cacheFactory.DoneWithCache(s.namespaceCache)
	}
	if err := s.cacheFactory.Stop(gvk); err != nil {
		return fmt.Errorf("reset: %w", err)
	}

	if gvk == namespaceGVK {
		if err := s.initializeNamespaceCache(); err != nil {
			return err
		}
	}
	return nil
}

func defaultInitializeCacheFactory() (CacheFactory, error) {
	informerFactory, err := factory.NewCacheFactory(factory.CacheFactoryOptions{})
	if err != nil {
		return nil, err
	}
	return informerFactory, nil
}

// initializeNamespaceCache warms up the namespace cache as it is needed to process queries using options related to
// namespaces and projects.
func (s *Store) initializeNamespaceCache() error {
	buffer := WarningBuffer{}
	var nsSchema *types.APISchema

	if id := s.schemas.ByGVK(namespaceGVK); id != "" {
		nsSchema = s.schemas.Schema(id)
	}

	if nsSchema == nil {
		return fmt.Errorf("namespace schema not found")
	}

	// make sure any relevant columns are set to the ns schema
	if err := s.columnSetter.SetColumns(s.ctx, nsSchema); err != nil {
		return fmt.Errorf("failed to set columns for proxy stores namespace informer: %w", err)
	}

	// build table client
	client, err := s.clientGetter.TableAdminClient(nil, nsSchema, "", &buffer)
	if err != nil {
		return err
	}

	gvk := attributes.GVK(nsSchema)
	fields, cols := getFieldAndColInfo(nsSchema, gvk)
	// get any type-specific fields that steve is interested in (merge into map)
	for k, v := range getFieldForGVK(gvk) {
		fields[k] = v
	}

	// get the type-specific transform func
	transformFunc := s.transformBuilder.GetTransformFunc(gvk, cols, attributes.IsCRD(nsSchema), attributes.CRDJSONPathParsers(nsSchema))

	// get the ns informer
	tableClient := &tablelistconvert.Client{ResourceInterface: client}
	nsInformer, err := s.cacheFactory.CacheFor(s.ctx,
		fields,
		externalGVKDependencies[gvk],
		selfGVKDependencies[gvk],
		transformFunc,
		tableClient,
		gvk,
		false,
		true,
		watchlist.Disabled(nsSchema))
	if err != nil {
		return err
	}

	s.namespaceCache = nsInformer
	return nil
}

func getFieldForGVK(gvk k8sschema.GroupVersionKind) map[string]informer.IndexedField {
	fields := make(map[string]informer.IndexedField)
	// Add common fields
	for k, v := range commonIndexFields {
		fields[k] = v
	}
	// Add type-specific fields
	typeFields := TypeSpecificIndexedFields[gvkKey(gvk.Group, gvk.Version, gvk.Kind)]
	for k, v := range typeFields {
		fields[k] = v
	}
	return fields
}

func gvkKey(group, version, kind string) string {
	return group + "_" + version + "_" + kind
}

// getFieldAndColInfo converts object field names from types.APISchema's format into steve's
// cache.sql.informer's IndexedField format (e.g. "metadata.resourceVersion" is ["metadata", "resourceVersion"])
// It also returns type info for each field
func getFieldAndColInfo(s *types.APISchema, gvk k8sschema.GroupVersionKind) (map[string]informer.IndexedField, []common.ColumnDefinition) {
	fields := make(map[string]informer.IndexedField)
	colDefs := common.GetColumnDefinitions(s)
	typeGuidance := getTypeGuidance(colDefs, gvk)

	if colDefs != nil {
		for _, colDef := range colDefs {
			fieldStr := strings.TrimPrefix(colDef.Field, "$")
			fieldStr = strings.TrimPrefix(fieldStr, ".")
			fieldPath := queryhelper.SafeSplit(fieldStr)

			// Get type from typeGuidance if available
			fieldType := ""
			if typ, ok := typeGuidance[fieldStr]; ok {
				fieldType = typ
			}

			field := &informer.JSONPathField{
				Path: fieldPath,
				Type: fieldType,
			}
			fields[field.ColumnName()] = field
		}
	}

	return fields, colDefs
}

// ByID looks up a single object by its ID.
func (s *Store) ByID(apiOp *types.APIRequest, schema *types.APISchema, id string) (*unstructured.Unstructured, []types.Warning, error) {
	return s.byID(apiOp, schema, apiOp.Namespace, id)
}

func decodeParams(apiOp *types.APIRequest, target runtime.Object) error {
	return paramCodec.DecodeParameters(apiOp.Request.URL.Query(), metav1.SchemeGroupVersion, target)
}

func (s *Store) byID(apiOp *types.APIRequest, schema *types.APISchema, namespace, id string) (*unstructured.Unstructured, []types.Warning, error) {
	buffer := WarningBuffer{}
	k8sClient, err := metricsStore.Wrap(s.clientGetter.TableClient(apiOp, schema, namespace, &buffer))
	if err != nil {
		return nil, nil, err
	}

	opts := metav1.GetOptions{}
	if err := decodeParams(apiOp, &opts); err != nil {
		return nil, nil, err
	}

	obj, err := k8sClient.Get(apiOp, id, opts)
	rowToObject(obj)
	return obj, buffer, err
}

func moveFromUnderscore(obj map[string]interface{}) map[string]interface{} {
	if obj == nil {
		return nil
	}
	for k := range types.ReservedFields {
		v, ok := obj["_"+k]
		delete(obj, "_"+k)
		delete(obj, k)
		if ok {
			obj[k] = v
		}
	}
	return obj
}

func rowToObject(obj *unstructured.Unstructured) {
	if obj == nil {
		return
	}
	if obj.Object["kind"] != "Table" ||
		(obj.Object["apiVersion"] != "meta.k8s.io/v1" &&
			obj.Object["apiVersion"] != "meta.k8s.io/v1beta1") {
		return
	}

	items := tableToObjects(obj.Object)
	if len(items) == 1 {
		obj.Object = items[0].Object
	}
}

func tableToObjects(obj map[string]interface{}) []unstructured.Unstructured {
	var result []unstructured.Unstructured

	rows, _ := obj["rows"].([]interface{})
	for _, row := range rows {
		m, ok := row.(map[string]interface{})
		if !ok {
			continue
		}
		cells := m["cells"]
		object, ok := m["object"].(map[string]interface{})
		if !ok {
			continue
		}

		data.PutValue(object, cells, "metadata", "fields")
		result = append(result, unstructured.Unstructured{
			Object: object,
		})
	}

	return result
}

func returnErr(err error, c chan watch.Event) {
	c <- watch.Event{
		Type: watch.Error,
		Object: &metav1.Status{
			Message: err.Error(),
		},
	}
}

// WatchNames returns a channel of events filtered by an allowed set of names.
// In plain kubernetes, if a user has permission to 'list' or 'watch' a defined set of resource names,
// performing the list or watch will result in a Forbidden error, because the user does not have permission
// to list *all* resources.
// With this filter, the request can be performed successfully, and only the allowed resources will
// be returned in watch.
func (s *Store) WatchNames(apiOp *types.APIRequest, schema *types.APISchema, w types.WatchRequest, names sets.Set[string]) (chan watch.Event, error) {
	buffer := &WarningBuffer{}
	adminClient, err := s.clientGetter.TableAdminClientForWatch(apiOp, schema, "", buffer)
	if err != nil {
		return nil, err
	}
	c, err := s.watch(apiOp, schema, w, adminClient)
	if err != nil {
		return nil, err
	}

	result := make(chan watch.Event)
	go func() {
		defer close(result)
		for item := range c {
			if item.Type == watch.Error {
				if status, ok := item.Object.(*metav1.Status); ok {
					logrus.Debugf("WatchNames received error: %s", status.Message)
				} else {
					logrus.Debugf("WatchNames received error: %v", item)
				}
				result <- item
				continue
			}

			m, err := meta.Accessor(item.Object)
			if err != nil {
				logrus.Debugf("WatchNames cannot process unexpected object: %s", err)
				continue
			}

			if names.Has(m.GetName()) {
				result <- item
			}
		}
	}()

	return result, nil
}

// Watch returns a channel of events for a list or resource.
func (s *Store) Watch(apiOp *types.APIRequest, schema *types.APISchema, w types.WatchRequest) (chan watch.Event, error) {
	buffer := &WarningBuffer{}
	client, err := s.clientGetter.TableAdminClientForWatch(apiOp, schema, "", buffer)
	if err != nil {
		return nil, err
	}
	return s.watch(apiOp, schema, w, client)
}

type Watchers struct {
	watchers map[string]struct{}
}

func newWatchers() *Watchers {
	return &Watchers{
		watchers: make(map[string]struct{}),
	}
}

func (s *Store) watch(apiOp *types.APIRequest, schema *types.APISchema, w types.WatchRequest, client dynamic.ResourceInterface) (chan watch.Event, error) {
	ctx := apiOp.Context()
	inf, doneFn, err := s.cacheForWithDeps(ctx, apiOp, schema)
	if err != nil {
		return nil, err
	}

	// Cancel watch if the informer is shutdown
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-inf.Context().Done():
			cancel()
		case <-ctx.Done():
		}
	}()

	var selector labels.Selector
	if w.Selector != "" {
		selector, err = labels.Parse(w.Selector)
		if err != nil {
			return nil, fmt.Errorf("invalid selector: %w", err)
		}
	}

	// Some resources (eg: ext.cattle.io Tokens and Kubeconfigs) scope
	// visibility to their owning user by something other than RBAC -- see
	// pkg/resources/ownership. ListByPartitions already applies that
	// scoping to list/count results; apply the same scoping here so watch
	// events for such resources aren't broadcast to every subscriber
	// regardless of ownership.
	gvk := attributes.GVK(schema)
	ownershipFilter, hasOwnershipFilter := ownership.Lookup(gvk)
	var ownerUserInfo user.Info
	var ownerIsAdmin bool
	if hasOwnershipFilter {
		accessSet := accesscontrol.AccessSetFromAPIRequest(apiOp)
		// See ListByPartitions above for how isAdmin is determined.
		ownerIsAdmin = accessSet != nil && accessSet.Grants("list", k8sschema.GroupResource{
			Resource: "*",
		}, "", "")
		ownerUserInfo, _ = request.UserFrom(apiOp.Request.Context())
	}

	result := make(chan watch.Event)
	go func() {
		defer cancel()
		defer doneFn()
		defer close(result)

		idNamespace, _ := kv.RSplit(w.ID, "/")
		if idNamespace == "" {
			idNamespace = apiOp.Namespace
		}

		opts := informer.WatchOptions{
			ResourceVersion: w.Revision,
			Filter: informer.WatchFilter{
				ID:        w.ID,
				Namespace: idNamespace,
				Selector:  selector,
			},
		}

		events := result
		if hasOwnershipFilter {
			// Interpose an unfiltered channel between the informer and the
			// caller-visible result channel so each event's ownership can be
			// checked before it's forwarded.
			unfiltered := make(chan watch.Event)
			events = unfiltered
			forwarderDone := make(chan struct{})
			go func() {
				defer close(forwarderDone)
				for event := range unfiltered {
					if event.Type == watch.Error {
						result <- event
						continue
					}
					m, err := meta.Accessor(event.Object)
					if err != nil {
						logrus.Debugf("watch cannot process unexpected object: %s", err)
						continue
					}
					if !ownershipFilter.Matches(ownerUserInfo, ownerIsAdmin, m.GetLabels()) {
						continue
					}
					result <- event
				}
			}()
			defer func() {
				close(unfiltered)
				<-forwarderDone
			}()
		}

		err := inf.ByOptionsLister.Watch(ctx, opts, events)
		if err != nil {
			returnErr(err, result)
			return
		}
		logrus.Debugf("closing watcher for %s", schema.ID)
	}()
	return result, nil
}

// Create creates a single object in the store.
func (s *Store) Create(apiOp *types.APIRequest, schema *types.APISchema, params types.APIObject) (*unstructured.Unstructured, []types.Warning, error) {
	var resp *unstructured.Unstructured

	input := params.Data()

	if input == nil {
		input = data.Object{}
	}

	name := types.Name(input)
	namespace := types.Namespace(input)
	generateName := input.String("metadata", "generateName")

	if name == "" && generateName == "" {
		prefix := schema.ID[0:1] + "-"
		if gvk := attributes.GVK(schema); gvk.Kind != "" {
			prefix = converter.GenerateNamePrefix(gvk.Kind)
		}
		input.SetNested(prefix, "metadata", "generateName")
	}

	if attributes.Namespaced(schema) && namespace == "" {
		if apiOp.Namespace == "" {
			return nil, nil, apierror.NewAPIError(validation.InvalidBodyContent, errNamespaceRequired)
		}

		namespace = apiOp.Namespace
		input.SetNested(namespace, "metadata", "namespace")
	}

	gvk := attributes.GVK(schema)
	input["apiVersion"], input["kind"] = gvk.ToAPIVersionAndKind()

	buffer := WarningBuffer{}
	k8sClient, err := metricsStore.Wrap(s.clientGetter.Client(apiOp, schema, namespace, &buffer))
	if err != nil {
		return nil, nil, err
	}

	opts := metav1.CreateOptions{}
	if err := decodeParams(apiOp, &opts); err != nil {
		return nil, nil, err
	}

	resp, err = k8sClient.Create(apiOp, &unstructured.Unstructured{Object: input}, opts)
	rowToObject(resp)
	return resp, buffer, err
}

// Update updates a single object in the store.
func (s *Store) Update(apiOp *types.APIRequest, schema *types.APISchema, params types.APIObject, id string) (*unstructured.Unstructured, []types.Warning, error) {
	var (
		err   error
		input = params.Data()
	)

	if input == nil {
		input = data.Object{}
	}

	namespace := types.Namespace(input)
	if attributes.Namespaced(schema) && namespace == "" {
		if apiOp.Namespace == "" {
			return nil, nil, apierror.NewAPIError(validation.InvalidBodyContent, errNamespaceRequired)
		}

		namespace = apiOp.Namespace
		input.SetNested(namespace, "metadata", "namespace")
	}

	buffer := WarningBuffer{}
	k8sClient, err := metricsStore.Wrap(s.clientGetter.Client(apiOp, schema, namespace, &buffer))
	if err != nil {
		return nil, nil, err
	}

	if apiOp.Method == http.MethodPatch {
		bytes, err := io.ReadAll(io.LimitReader(apiOp.Request.Body, 2<<20))
		if err != nil {
			return nil, nil, err
		}

		pType := apitypes.StrategicMergePatchType
		if contentType := apiOp.Request.Header.Get("Content-Type"); contentType != "" {
			pType = apitypes.PatchType(contentType)
		}

		opts := metav1.PatchOptions{}
		if err := decodeParams(apiOp, &opts); err != nil {
			return nil, nil, err
		}

		if pType == apitypes.StrategicMergePatchType {
			data := map[string]interface{}{}
			if err := json.Unmarshal(bytes, &data); err != nil {
				return nil, nil, err
			}
			data = moveFromUnderscore(data)
			bytes, err = json.Marshal(data)
			if err != nil {
				return nil, nil, err
			}
		}

		resp, err := k8sClient.Patch(apiOp, id, pType, bytes, opts)
		if err != nil {
			return nil, nil, err
		}

		return resp, buffer, nil
	}

	resourceVersion := input.String("metadata", "resourceVersion")
	if resourceVersion == "" {
		return nil, nil, errors.New(errResourceVersionRequired)
	}

	gvk := attributes.GVK(schema)
	input["apiVersion"], input["kind"] = gvk.ToAPIVersionAndKind()

	opts := metav1.UpdateOptions{}
	if err := decodeParams(apiOp, &opts); err != nil {
		return nil, nil, err
	}

	resp, err := k8sClient.Update(apiOp, &unstructured.Unstructured{Object: moveFromUnderscore(input)}, metav1.UpdateOptions{})
	if err != nil {
		return nil, nil, err
	}

	rowToObject(resp)
	return resp, buffer, nil
}

// Delete deletes an object from a store.
func (s *Store) Delete(apiOp *types.APIRequest, schema *types.APISchema, id string) (*unstructured.Unstructured, []types.Warning, error) {
	opts := metav1.DeleteOptions{}
	if err := decodeParams(apiOp, &opts); err != nil {
		return nil, nil, nil
	}

	buffer := WarningBuffer{}
	k8sClient, err := metricsStore.Wrap(s.clientGetter.Client(apiOp, schema, apiOp.Namespace, &buffer))
	if err != nil {
		return nil, nil, err
	}

	if err := k8sClient.Delete(apiOp, id, opts); err != nil {
		return nil, nil, err
	}

	obj, _, err := s.byID(apiOp, schema, apiOp.Namespace, id)
	if err != nil {
		// ignore lookup error
		return nil, nil, validation.ErrorCode{
			Status: http.StatusNoContent,
		}
	}
	return obj, buffer, nil
}

var TypeGuidanceTable = map[k8sschema.GroupVersionKind]map[string]string{
	{Group: "", Version: "v1", Kind: "Secret"}: {
		"metadata.fields[2]": "INT",
	},
	{Group: "", Version: "v1", Kind: "ServiceAccount"}: {
		"metadata.fields[1]": "INT",
	},
	{Group: "", Version: "v1", Kind: "ConfigMap"}: {
		"metadata.fields[1]": "INT",
	},
}

func getTypeGuidance(cols []common.ColumnDefinition, gvk k8sschema.GroupVersionKind) map[string]string {
	guidance := make(map[string]string)
	ptn := regexp.MustCompile(`(?i)\bnumber of\b`)
	for _, col := range cols {
		td := col.TableColumnDefinition
		// These come from k8s.io/kubernetes/pkg/printers/internalversion
		// Some 'number of' fields are declared to be string, but we want to
		// sort those numbers numerically (like the POD # of a pod)
		colType := td.Type
		// Strip the parts off separately in case there's no '$' at the start
		trimmedField := strings.TrimPrefix(col.Field, "$")
		trimmedField = strings.TrimPrefix(trimmedField, ".")
		if colType == "integer" || colType == "boolean" || ptn.MatchString(td.Description) {
			// TODO: What do "REAL" (float) types look like?
			colType = "INT"
		}
		if colType != "string" {
			// Strip the parts off separately in case t
			guidance[trimmedField] = colType
		}
	}
	tg, ok := TypeGuidanceTable[gvk]
	if ok {
		for k, v := range tg {
			guidance[k] = v
		}
	}
	return guidance
}

// ListByPartitions returns:
//   - an unstructured list of resources belonging to any of the specified partitions
//   - the total number of resources (returned list might be a subset depending on pagination options in apiOp)
//   - a summary object, containing the possible values for each field specified in a summary= subquery
//   - a continue token, if there are more pages after the returned one
//   - an error instead of all of the above if anything went wrong
func (s *Store) ListByPartitions(apiOp *types.APIRequest, apiSchema *types.APISchema, partitions []partition.Partition) (list *unstructured.UnstructuredList, total int, summary *types.APISummary, continueToken string, err error) {
	ctx, cancel := context.WithCancel(apiOp.Context())
	defer cancel()

	inf, doneFn, err := s.cacheForWithDeps(ctx, apiOp, apiSchema)
	if err != nil {
		return
	}
	defer doneFn()

	gvk := attributes.GVK(apiSchema)
	var opts sqltypes.ListOptions
	opts, err = listprocessor.ParseQuery(apiOp, gvk.Kind)
	if err != nil {
		var apiError *apierror.APIError
		if errors.As(err, &apiError) {
			if apiError.Code.Status == http.StatusNoContent {
				list = &unstructured.UnstructuredList{}
				resourceVersion := inf.ByOptionsLister.GetLatestResourceVersion()
				if len(resourceVersion) > 0 {
					list.SetResourceVersion(resourceVersion[0])
				}
				return
			}
		}
		return
	}

	if f, ok := ownership.Lookup(gvk); ok {
		accessSet := accesscontrol.AccessSetFromAPIRequest(apiOp)
		// See https://github.com/rancher/rancher/blob/7266e5e624f0d610c76ab0af33e30f5b72e11f61/pkg/ext/stores/tokens/tokens.go#L1186C2-L1195C3
		// for similar code on how we determine if a user is admin
		isAdmin := accessSet != nil && accessSet.Grants("list", k8sschema.GroupResource{
			Resource: "*",
		}, "", "")
		userInfo, ok := request.UserFrom(apiOp.Request.Context())
		if !ok {
			err = apierror.NewAPIError(validation.MissingRequired, "failed to get user info from the request.Context object")
			return
		}
		if orFilter := f.SQLFilter(userInfo, isAdmin); orFilter != nil {
			opts.Filters = append(opts.Filters, *orFilter)
		}
	}

	list, total, summary, continueToken, err = inf.ListByOptions(apiOp.Context(), &opts, partitions, apiOp.Namespace)
	if err != nil {
		if errors.Is(err, informer.ErrInvalidColumn) {
			err = apierror.NewAPIError(validation.InvalidBodyContent, err.Error())
		} else if errors.Is(err, informer.ErrUnknownRevision) {
			err = apierror.NewAPIError(validation.ErrorCode{Code: err.Error(), Status: http.StatusBadRequest}, err.Error())
		} else {
			err = fmt.Errorf("listbyoptions %v: %w", gvk, err)
		}
	} else if opts.IncludeAssociatedData {
		err = s.AugmentRelationships(ctx, gvk, list, apiOp)
	}

	return
}

func (s *Store) AugmentRelationships(ctx context.Context, gvk k8sschema.GroupVersionKind, list *unstructured.UnstructuredList, apiOp *types.APIRequest) error {
	type GVKWithSchemaName struct {
		gvk          k8sschema.GroupVersionKind
		schemaName   string
		useSelectors bool
	}
	podGVK := k8sschema.GroupVersionKind{Group: "", Version: "v1", Kind: "Pod"}
	jobGVK := k8sschema.GroupVersionKind{Group: "batch", Version: "v1", Kind: "Job"}
	dependentChildInfoFromParentGVK := map[k8sschema.GroupVersionKind]GVKWithSchemaName{
		k8sschema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}:  {podGVK, "pod", true},
		k8sschema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "DaemonSet"}:   {podGVK, "pod", true},
		k8sschema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "ReplicaSet"}:  {podGVK, "pod", true},
		k8sschema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "StatefulSet"}: {podGVK, "pod", true},
		k8sschema.GroupVersionKind{Group: "batch", Version: "v1", Kind: "Job"}:        {podGVK, "pod", true},
		k8sschema.GroupVersionKind{Group: "batch", Version: "v1", Kind: "CronJob"}:    {jobGVK, "batch.job", false},
	}
	childInfo, ok := dependentChildInfoFromParentGVK[gvk]
	if !ok {
		logrus.Warnf("No associatedData defined for GVK %s", gvk)
		return nil
	}
	schemas1 := apiOp.Schemas
	schemas2 := schemas1.Schemas
	dependentSchema, ok := schemas2[childInfo.schemaName]
	if !ok {
		// trace log because this is expected behaviour in most cases -
		// there must be a reason why the user has read access to the parent resource only
		logrus.Tracef("no read-access for resource %s", childInfo.schemaName)
		return nil
	}
	childResourceInf, doneCache, err := s.cacheForWithDeps(ctx, apiOp, dependentSchema)
	if err != nil {
		return err
	}
	defer doneCache()
	accessList := accesscontrol.GetAccessListMap(dependentSchema)
	return childResourceInf.AugmentList(ctx, list, childInfo.gvk, childInfo.schemaName, childInfo.useSelectors, accessList)
}

// WatchByPartitions returns a channel of events for a list or resource belonging to any of the specified partitions
func (s *Store) WatchByPartitions(apiOp *types.APIRequest, schema *types.APISchema, wr types.WatchRequest, partitions []partition.Partition) (chan watch.Event, error) {
	ctx, cancel := context.WithCancel(apiOp.Context())
	apiOp = apiOp.Clone().WithContext(ctx)

	eg := errgroup.Group{}

	result := make(chan watch.Event)

	for _, partition := range partitions {
		p := partition
		eg.Go(func() error {
			defer cancel()
			c, err := s.watchByPartition(p, apiOp, schema, wr)
			if err != nil {
				return err
			}
			for i := range c {
				result <- i
			}
			return nil
		})
	}

	go func() {
		defer close(result)
		<-ctx.Done()
		eg.Wait()
		cancel()
	}()

	return result, nil
}

// watchByPartition returns a channel of events for a list or resource belonging to a specified partition
func (s *Store) watchByPartition(partition partition.Partition, apiOp *types.APIRequest, schema *types.APISchema, wr types.WatchRequest) (chan watch.Event, error) {
	if partition.Passthrough {
		return s.Watch(apiOp, schema, wr)
	}

	apiOp.Namespace = partition.Namespace
	if partition.All {
		return s.Watch(apiOp, schema, wr)
	}
	return s.WatchNames(apiOp, schema, wr, partition.Names)
}

func (s *Store) cacheForWithDeps(ctx context.Context, apiOp *types.APIRequest, apiSchema *types.APISchema) (*factory.Cache, func(), error) {
	var doneCacheFns []func()
	doneCache := func() {
		length := len(doneCacheFns)
		for i := range length {
			fn := doneCacheFns[length-1-i]
			fn()
		}
	}

	gvk := attributes.GVK(apiSchema)
	// provisioning.cattle.io.clusters depends on information from management.cattle.io.clusters
	// so we must initialize this one as well
	if gvk == pcioClusterGvk {
		var mgmtSchema *types.APISchema
		if id := s.schemas.ByGVK(k8sschema.GroupVersionKind{
			Group:   "management.cattle.io",
			Version: "v3",
			Kind:    "Cluster",
		}); id != "" {
			mgmtSchema = s.schemas.Schema(id)
		}

		if mgmtSchema == nil {
			return nil, nil, fmt.Errorf("management cluster schema not found")
		}

		mgmtClusterInf, err := s.cacheFor(ctx, nil, mgmtSchema)
		if err != nil {
			return nil, nil, err
		}
		doneCacheFns = append(doneCacheFns, func() {
			s.cacheFactory.DoneWithCache(mgmtClusterInf)
		})
	} else if gvk == secretGVK {
		// v1.secrets depend on management.cattle.io.projects.
		// On clusters without the projects CRD — every downstream cluster —
		// the reflector LIST returns 404 forever, WaitForCacheSync never
		// returns, and every /v1/secrets request hangs.
		if id := s.schemas.ByGVK(mcioProjectGvk); id != "" {
			mcioProjectSchema := types.APISchema{
				Schema: &schemas.Schema{
					Attributes: map[string]interface{}{
						"group":      "management.cattle.io",
						"version":    "v3",
						"kind":       "Project",
						"resource":   "projects",
						"verbs":      []string{"get", "list", "watch"},
						"namespaced": true,
					},
				},
			}
			mcioProjectInf, err := s.cacheFor(ctx, nil, &mcioProjectSchema)
			if err != nil {
				return nil, nil, err
			}
			doneCacheFns = append(doneCacheFns, func() {
				s.cacheFactory.DoneWithCache(mcioProjectInf)
			})
		}
	}

	inf, err := s.cacheFor(ctx, apiOp, apiSchema)
	if err != nil {
		doneCache()
		return nil, nil, err
	}
	doneCacheFns = append(doneCacheFns, func() {
		s.cacheFactory.DoneWithCache(inf)
	})

	return inf, doneCache, nil
}

// cacheFor returns the cache for apiSchema's GVK.
//
// A schema refresh (eg: a CRD's printer columns changing) resets that GVK's informer. A request
// that resolved its schema just before the refresh can then create the informer *after* the reset
// already ran, so the informer is built from the old columns and nothing resets it again: it stays
// stale until the next refresh. Two things prevent that here:
//
//   - the cache is configured from the schema currently registered in the collection rather than
//     from the (possibly older) copy carried by the request, so a late request cannot downgrade an
//     informer that was already built from a newer schema;
//   - the configuration is compared against the collection again once the informer exists. If a
//     refresh landed in between, the cache is released, the GVK is reset and we retry.
//
// Only the cache configuration comes from the collection; the request is still served according to
// the schema it carries.
func (s *Store) cacheFor(ctx context.Context, apiOp *types.APIRequest, apiSchema *types.APISchema) (*factory.Cache, error) {
	const maxStaleRetries = 3
	for attempt := 0; ; attempt++ {
		cfgSchema := s.currentSchema(apiSchema)
		if cfgSchema != apiSchema && cacheConfigChanged(apiSchema, cfgSchema) {
			logrus.Debugf("schema %s: request carries an older schema than the collection, configuring the cache from the collection", apiSchema.ID)
		}
		var err error
		var inf *factory.Cache
		// cfgSchema is replaced by the schema the cache was actually built from: cacheForSchema may have retried with a
		// newer one, and comparing against the old one would reset a cache that is already current.
		inf, cfgSchema, err = s.cacheForSchema(ctx, apiOp, apiSchema, cfgSchema)
		if err != nil {
			return inf, err
		}
		if attempt >= maxStaleRetries {
			if latest := s.currentSchema(apiSchema); latest != cfgSchema && cacheConfigChanged(cfgSchema, latest) {
				logrus.Warnf("schema %s still changing after %d resets, returning a possibly stale cache", apiSchema.ID, attempt)
			}
			return inf, nil
		}
		latest := s.currentSchema(apiSchema)
		if latest == cfgSchema || !cacheConfigChanged(cfgSchema, latest) {
			return inf, nil
		}
		logrus.Debugf("schema %s changed while its cache was being built, resetting the cache", apiSchema.ID)
		s.cacheFactory.DoneWithCache(inf)
		if err := s.Reset(attributes.GVK(apiSchema)); err != nil {
			return nil, fmt.Errorf("reset stale cache for %s: %w", apiSchema.ID, err)
		}
	}
}

// currentSchema returns the schema currently registered for apiSchema's ID. It falls back to
// apiSchema when the collection doesn't know that ID. That is the case for the schemas that
// cacheForWithDeps builds by hand (for the management.cattle.io Cluster and Project dependencies):
// they have no ID and were never added to the collection.
func (s *Store) currentSchema(apiSchema *types.APISchema) *types.APISchema {
	if s.schemas == nil {
		return apiSchema
	}
	if latest := s.schemas.Schema(apiSchema.ID); latest != nil {
		return latest
	}
	return apiSchema
}

// cacheConfigChanged reports whether the two schemas would produce differently configured caches.
// It uses the same comparison as schematracker (columns and CRD JSONPath expressions), which decides when a GVK
// gets reset.
func cacheConfigChanged(a, b *types.APISchema) bool {
	return !slices.Equal(common.GetColumnDefinitions(a), common.GetColumnDefinitions(b)) ||
		!maps.Equal(attributes.CRDJSONPathExpressions(a), attributes.CRDJSONPathExpressions(b))
}

// cacheForSchema builds (or fetches) the cache for apiSchema's GVK, configured from cfgSchema. If the cache is reset
// while it is being created, it retries with the then-current schema, so it also returns the schema the returned cache
// was actually configured from, which callers must use for any later comparison.
func (s *Store) cacheForSchema(ctx context.Context, apiOp *types.APIRequest, apiSchema, cfgSchema *types.APISchema) (*factory.Cache, *types.APISchema, error) {
	if !canList(apiSchema) {
		return nil, cfgSchema, apierror.NewAPIError(validation.MethodNotAllowed, fmt.Sprintf("resource %s is not a listable resource", apiSchema.ID))
	}
	// warnings from inside the informer are discarded
	buffer := WarningBuffer{}
	client, err := s.clientGetter.TableAdminClient(apiOp, apiSchema, "", &buffer)
	if err != nil {
		return nil, cfgSchema, err
	}

	gvk := attributes.GVK(apiSchema)

	// A concurrent schema/column definition change can reset gvk's cache (see
	// factory.ErrCacheReset) right as we're waiting for it to become ready, canceling our
	// wait. That's a transient race, not a real failure, and the cache is immediately usable
	// again once Stop() returns - so retry a few times instead of failing the request.
	const maxCacheResetRetries = 3
	const cacheResetRetryDelay = 25 * time.Millisecond
	var inf *factory.Cache
	for attempt := 0; attempt <= maxCacheResetRetries; attempt++ {
		if attempt > 0 {
			// Stop() cancels the informer's context before it takes the lock held by an in-flight creation, so an
			// immediate retry can win the lock and fail on the still-canceled context. Give Stop() time to finish.
			select {
			case <-ctx.Done():
				return nil, cfgSchema, fmt.Errorf("cachefor %v: %w", gvk, ctx.Err())
			case <-time.After(time.Duration(attempt) * cacheResetRetryDelay):
			}
			// The schema we were given predates the change that reset the cache, so use the current one.
			cfgSchema = s.currentSchema(apiSchema)
		}

		// TODO: All this field information is only needed when `s.cf.CacheFor` needs to build the tables.
		// We should instead pass in a function to return the needed field info, rather than calculate it every time.
		fields, cols := getFieldAndColInfo(cfgSchema, gvk)
		// Merge type-specific fields into map
		for k, v := range getFieldForGVK(gvk) {
			fields[k] = v
		}

		transformFunc := s.transformBuilder.GetTransformFunc(gvk, cols, attributes.IsCRD(cfgSchema), attributes.CRDJSONPathParsers(cfgSchema))
		tableClient := &tablelistconvert.Client{ResourceInterface: client}
		ns := attributes.Namespaced(cfgSchema)

		inf, err = s.cacheFactory.CacheFor(ctx, fields, externalGVKDependencies[gvk], selfGVKDependencies[gvk], transformFunc, tableClient, gvk, ns, controllerschema.IsListWatchable(cfgSchema), watchlist.Disabled(cfgSchema))
		if err == nil || !errors.Is(err, factory.ErrCacheReset) {
			break
		}
	}
	if err != nil {
		return nil, cfgSchema, fmt.Errorf("cachefor %v: %w", gvk, err)
	}
	return inf, cfgSchema, nil
}

func canList(schema *types.APISchema) bool {
	for _, verb := range attributes.Verbs(schema) {
		if verb == "list" {
			return true
		}
	}

	return false
}
