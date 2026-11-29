// Package v1alpha1 contains the DrainPolicy API.
// +kubebuilder:object:generate=true
// +groupName=ebb.umer.dev
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	// GroupVersion is the group and version for DrainPolicy.
	GroupVersion = schema.GroupVersion{Group: "ebb.umer.dev", Version: "v1alpha1"}

	// SchemeBuilder registers the types in this package.
	SchemeBuilder = runtime.NewSchemeBuilder(addKnownTypes)

	// AddToScheme adds the types in this package to a scheme.
	AddToScheme = SchemeBuilder.AddToScheme
)

func addKnownTypes(s *runtime.Scheme) error {
	s.AddKnownTypes(GroupVersion, &DrainPolicy{}, &DrainPolicyList{})
	metav1.AddToGroupVersion(s, GroupVersion)
	return nil
}
