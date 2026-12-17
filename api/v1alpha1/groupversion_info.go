// Package v1alpha1 contains the initial regional PostgresCluster API.
// +kubebuilder:object:generate=true
// +groupName=postgres.example.com
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	GroupVersion  = schema.GroupVersion{Group: "postgres.example.com", Version: "v1alpha1"}
	SchemeBuilder = runtime.NewSchemeBuilder(addKnownTypes)
	AddToScheme   = SchemeBuilder.AddToScheme
)

func addKnownTypes(scheme *runtime.Scheme) error {
	scheme.AddKnownTypes(GroupVersion,
		&PostgresCluster{}, &PostgresClusterList{},
		&PostgresOperation{}, &PostgresOperationList{},
		&PostgresBackup{}, &PostgresBackupList{},
		&PostgresBackupRepository{}, &PostgresBackupRepositoryList{},
	)
	metav1.AddToGroupVersion(scheme, GroupVersion)
	return nil
}
