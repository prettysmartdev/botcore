package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Kind of a token.
type TokenKind string

const (
	ServiceToken TokenKind = "service"
	RunnerToken  TokenKind = "runner"
	AdminToken   TokenKind = "admin"
)

// BotcoreToken is a token of an installation. The operator makes it, writes it into a
// Secret and stores only its SHA-256 with botcore. It rotates the token when it is
// asked to, and revokes it when the resource is deleted.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=bct
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Botcore",type=string,JSONPath=`.spec.botcore.name`
// +kubebuilder:printcolumn:name="Kind",type=string,JSONPath=`.spec.kind`
// +kubebuilder:printcolumn:name="Secret",type=string,JSONPath=`.status.secretName`
// +kubebuilder:printcolumn:name="Token",type=string,JSONPath=`.status.active.id`,description="The id of the token, as botcore token list has it"
// +kubebuilder:printcolumn:name="Rotated",type=date,JSONPath=`.status.active.since`
// +kubebuilder:printcolumn:name="Status",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].reason`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]{0,50}[a-z0-9])?$')",message="the name must be at most 52 lower-case letters, digits and hyphens, because the names of the Jobs are made from it"
type BotcoreToken struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +required
	Spec BotcoreTokenSpec `json:"spec"`
	// +optional
	Status BotcoreTokenStatus `json:"status,omitempty"`
}

// BotcoreTokenList is a list of BotcoreToken.
//
// +kubebuilder:object:root=true
type BotcoreTokenList struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []BotcoreToken `json:"items"`
}

// BotcoreTokenSpec says what a token may do and where it goes. What it may do can't
// be changed in a token that is stored, so a change of these fields rotates it.
//
// +kubebuilder:validation:XValidation:rule="self.kind == 'service' ? has(self.scope) && has(self.verbs) && size(self.verbs) > 0 : !has(self.scope) && !has(self.verbs)",message="a service token needs scope and verbs, and no other kind has them"
// +kubebuilder:validation:XValidation:rule="self.kind == 'runner' ? has(self.runtimes) && size(self.runtimes) > 0 && has(self.tenants) && size(self.tenants) > 0 : !has(self.runtimes) && !has(self.tenants) && !has(self.spawns)",message="a runner token needs runtimes and tenants, and no other kind has runtimes, tenants or spawns"
// +kubebuilder:validation:XValidation:rule="has(self.secretName) == has(oldSelf.secretName) && (!has(self.secretName) || self.secretName == oldSelf.secretName)",message="secretName can't be changed; make another BotcoreToken"
type BotcoreTokenSpec struct {
	// Botcore is the installation, in the same namespace.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="botcore can't be changed; make another BotcoreToken"
	Botcore LocalRef `json:"botcore"`
	// Kind is service for an app, runner for a runner and admin for everything.
	// +kubebuilder:validation:Enum=service;runner;admin
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="kind can't be changed; make another BotcoreToken"
	Kind TokenKind `json:"kind"`

	// Scope is what a service token may see at most, as tiers with slashes between them,
	// such as acme/eng. The first is the tenant.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=2063
	// +optional
	Scope string `json:"scope,omitempty"`
	// Verbs are what a service token may do there.
	// +kubebuilder:validation:items:Enum=read;write;decide
	// +optional
	// +listType=set
	Verbs []string `json:"verbs,omitempty"`

	// Runtimes are those that a runner token may serve.
	// +kubebuilder:validation:MaxItems=100
	// +kubebuilder:validation:items:MinLength=1
	// +optional
	// +listType=set
	Runtimes []string `json:"runtimes,omitempty"`
	// Tenants are those whose threads a runner token may have.
	// +kubebuilder:validation:MaxItems=100
	// +kubebuilder:validation:items:MinLength=1
	// +optional
	// +listType=set
	Tenants []string `json:"tenants,omitempty"`
	// Spawns are more runtimes on which the turns of a runner token may start children.
	// +kubebuilder:validation:MaxItems=100
	// +kubebuilder:validation:items:MinLength=1
	// +optional
	// +listType=set
	Spawns []string `json:"spawns,omitempty"`

	// SecretName is the Secret that the operator makes, by default with the name of this
	// resource. It has the keys token and url. The operator doesn't touch one that
	// somebody else has made.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	SecretName string `json:"secretName,omitempty"`
	// Rotation is any text. When it changes, the token is replaced by a new one. A date
	// says best why.
	// +kubebuilder:validation:MaxLength=256
	// +optional
	Rotation string `json:"rotation,omitempty"`
	// Overlap is how long the old token goes on working after the Secret has the new
	// one, so that whoever uses it can load it. With 0s it is revoked at once. That of a
	// RunnerPool also works for as long as a pod is there that may have it.
	// +kubebuilder:default="10m"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s') && duration(self) <= duration('720h')",message="overlap must be between 0s and 720h"
	// +optional
	Overlap *metav1.Duration `json:"overlap,omitempty"`
}

// BotcoreTokenStatus is where a token is. It never has a token, only ids and the
// SHA-256 that botcore stores.
type BotcoreTokenStatus struct {
	// ObservedGeneration is the generation of the resource that this is about.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// SecretName is the Secret with the token.
	// +optional
	SecretName string `json:"secretName,omitempty"`
	// Active is the token in the Secret.
	// +optional
	Active *IssuedToken `json:"active,omitempty"`
	// Pending is a token that is being stored and is in no Secret yet.
	// +optional
	Pending *IssuedToken `json:"pending,omitempty"`
	// Retiring are tokens that are to be revoked, and when. Those that were in the Secret
	// are in the order in which they came there.
	// +optional
	// +listType=map
	// +listMapKey=id
	Retiring []RetiringToken `json:"retiring,omitempty"`
	// Installation is what the last Job for this token ran with, so that the token can be
	// revoked although the Botcore is gone.
	// +optional
	Installation *Installation `json:"installation,omitempty"`
	// Conditions are Ready, Progressing and Degraded.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// IssuedToken is a token that the operator made.
type IssuedToken struct {
	// ID of the token, which is no secret. "botcore token list" shows it.
	ID string `json:"id"`
	// SHA256 of the token, in hexadecimal, as botcore stores it.
	SHA256 string `json:"sha256"`
	// Rotation is the one in the spec that the token was made for.
	// +optional
	Rotation string `json:"rotation,omitempty"`
	// Grant is a checksum of what the token may do.
	Grant string `json:"grant"`
	// StoreGeneration is that of the database that is known to have the token. When it
	// changes, the operator stores the same token again, because a restored database may
	// not have it.
	// +optional
	StoreGeneration string `json:"storeGeneration,omitempty"`
	// RuntimeIDs are the runtime_id that botcore's metrics have for the runtimes of a
	// runner token. botcore's database makes them, and botcore says them when it stores
	// the token. The pools are scaled by them.
	// +optional
	// +listType=atomic
	RuntimeIDs []string `json:"runtimeIDs,omitempty"`
	// Since is when it was made or, for the active one, when it came into the Secret.
	Since metav1.Time `json:"since"`
}

// RetiringToken is a token that is to be revoked.
type RetiringToken struct {
	// ID of the token.
	ID string `json:"id"`
	// Since is when it came into the Secret. Without it, it never was there.
	// +optional
	Since *metav1.Time `json:"since,omitempty"`
	// RevokeAt is when.
	RevokeAt metav1.Time `json:"revokeAt"`
}

// Installation is what a Job needs to work on the database of a Botcore.
type Installation struct {
	// Image of botcore.
	Image string `json:"image"`
	// ImagePullPolicy of the image.
	// +optional
	ImagePullPolicy corev1.PullPolicy `json:"imagePullPolicy,omitempty"`
	// ImagePullSecrets for the image.
	// +optional
	// +listType=atomic
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`
	// ServiceAccountName that the Job runs as.
	// +optional
	ServiceAccountName string `json:"serviceAccountName,omitempty"`
	// URLSecret is where the database URL is.
	URLSecret KeyRef `json:"urlSecret"`
	// CASecret is the authority of the database's certificate.
	// +optional
	CASecret *KeyRef `json:"caSecret,omitempty"`
	// Schema of Postgres.
	// +optional
	Schema string `json:"schema,omitempty"`
}
