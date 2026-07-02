/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// DiscordChannelSpec defines the desired state of DiscordChannel
type DiscordChannelSpec struct {

	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Pattern=`^https://discord\.com/api/webhooks/\d+/[\w-]+$`
	WebHookURL string `json:"webhookURL"`
}

// DiscordChannelStatus defines the observed state of DiscordChannel.
type DiscordChannelStatus struct {
	// The status of each condition is one of True, False, or Unknown.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status"
// DiscordChannel is the Schema for the discordchannels API
type DiscordChannel struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of DiscordChannel
	// +required
	Spec DiscordChannelSpec `json:"spec"`

	// status defines the observed state of DiscordChannel
	// +optional
	Status DiscordChannelStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// DiscordChannelList contains a list of DiscordChannel
type DiscordChannelList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []DiscordChannel `json:"items"`
}

func init() {
	SchemeBuilder.Register(&DiscordChannel{}, &DiscordChannelList{})
}
