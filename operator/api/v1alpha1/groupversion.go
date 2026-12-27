// Package v1alpha1 has the resources that the operator works on: Botcore, an
// installation; BotcoreToken, a token of one; and RunnerPool, runners for one.
//
// +kubebuilder:object:generate=true
// +groupName=botcore.prettysmart.dev
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// GroupVersion is the group and the version of all resources here.
var GroupVersion = schema.GroupVersion{Group: "botcore.prettysmart.dev", Version: "v1alpha1"}

// AddToScheme makes the resources known to a scheme.
func AddToScheme(s *runtime.Scheme) error {
	s.AddKnownTypes(GroupVersion,
		&Botcore{}, &BotcoreList{},
		&BotcoreToken{}, &BotcoreTokenList{},
		&RunnerPool{}, &RunnerPoolList{})
	metav1.AddToGroupVersion(s, GroupVersion)
	return nil
}
