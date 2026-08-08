package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// CanaryStep is one stage of a progressive rollout.
type CanaryStep struct {
	// Weight is the percentage of total replicas to run as canary at this step.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	Weight int32 `json:"weight"`

	// PauseSeconds holds the rollout at this step after the canary is healthy,
	// giving metrics/alerts time to catch a bad release before more traffic shifts.
	// +kubebuilder:validation:Minimum=0
	// +optional
	PauseSeconds int32 `json:"pauseSeconds,omitempty"`
}

// HealthGate defines when a canary is considered failed.
type HealthGate struct {
	// ProgressDeadlineSeconds is the max time a step's canary may take to become
	// ready before the rollout is rolled back. Defaults to 120.
	// +kubebuilder:validation:Minimum=1
	// +optional
	ProgressDeadlineSeconds int32 `json:"progressDeadlineSeconds,omitempty"`

	// MaxRestarts is the total container restart budget across canary pods.
	// Exceeding it triggers immediate rollback. Defaults to 0 (any restart fails).
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxRestarts int32 `json:"maxRestarts,omitempty"`
}

// CanaryRolloutSpec defines the desired rollout.
type CanaryRolloutSpec struct {
	// TargetRef names the Deployment (same namespace) to roll out.
	// +kubebuilder:validation:MinLength=1
	TargetRef string `json:"targetRef"`

	// Image is the new container image to canary.
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// Container is the name of the container to update. Defaults to the first
	// container in the target's pod template.
	// +optional
	Container string `json:"container,omitempty"`

	// Steps is the sequence of canary weights. The rollout promotes (target
	// updated to Image, canary removed) after the last step passes its gate.
	// +kubebuilder:validation:MinItems=1
	Steps []CanaryStep `json:"steps"`

	// +optional
	HealthGate HealthGate `json:"healthGate,omitempty"`
}

// CanaryRolloutPhase is the lifecycle phase of a rollout.
type CanaryRolloutPhase string

const (
	PhaseProgressing CanaryRolloutPhase = "Progressing"
	PhasePromoting   CanaryRolloutPhase = "Promoting"
	PhaseSucceeded   CanaryRolloutPhase = "Succeeded"
	PhaseFailed      CanaryRolloutPhase = "Failed"
)

// CanaryRolloutStatus is the observed state. Everything needed to resume a
// rollout after an operator restart lives here or in the cluster itself.
type CanaryRolloutStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +optional
	Phase CanaryRolloutPhase `json:"phase,omitempty"`
	// StepIndex is the current step (0-based). Equal to len(steps) during promotion.
	// +optional
	StepIndex int32 `json:"stepIndex,omitempty"`
	// StepStartTime is when the current step began (deadline anchor).
	// +optional
	StepStartTime *metav1.Time `json:"stepStartTime,omitempty"`
	// CanaryReadySince is when the canary first became ready at this step
	// (pause anchor). Cleared when the step advances.
	// +optional
	CanaryReadySince *metav1.Time `json:"canaryReadySince,omitempty"`
	// OriginalReplicas is the target's replica count before the rollout started;
	// restored on rollback, promotion, and deletion.
	// +optional
	OriginalReplicas *int32 `json:"originalReplicas,omitempty"`
	// +optional
	CanaryReplicas int32 `json:"canaryReplicas,omitempty"`
	// +optional
	StableReplicas int32 `json:"stableReplicas,omitempty"`
	// Reason is a machine-readable explanation of the current phase.
	// +optional
	Reason string `json:"reason,omitempty"`
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=cro
// +kubebuilder:printcolumn:name="Target",type=string,JSONPath=`.spec.targetRef`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Step",type=integer,JSONPath=`.status.stepIndex`
// +kubebuilder:printcolumn:name="Canary",type=integer,JSONPath=`.status.canaryReplicas`
// +kubebuilder:printcolumn:name="Stable",type=integer,JSONPath=`.status.stableReplicas`

// CanaryRollout progressively shifts replicas from a stable Deployment to a
// canary running a new image, gated on health, with automatic rollback.
type CanaryRollout struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   CanaryRolloutSpec   `json:"spec,omitempty"`
	Status CanaryRolloutStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// CanaryRolloutList contains a list of CanaryRollout.
type CanaryRolloutList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []CanaryRollout `json:"items"`
}

func init() {
	SchemeBuilder.Register(&CanaryRollout{}, &CanaryRolloutList{})
}
