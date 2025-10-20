/*
Copyright 2025.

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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// FileReaderSpec defines the desired state of FileReader.
type FileReaderSpec struct {
	// INSERT ADDITIONAL SPEC FIELDS - desired state of cluster
	// Important: Run "make" to regenerate code after modifying this file

	// Required field: must be provided by the user
	// +kubebuilder:validation:Required
	FileName string `json:"fileName"`

	// Optional field with a default value
	// +kubebuilder:default="/mnt/data"
	StoragePath string `json:"storagePath,omitempty"`

	// Optional field with a default value
	// +kubebuilder:default="1Gi"
	StorageSize string `json:"storageSize,omitempty"`
}

// FileReaderStatus defines the observed state of FileReader.
type FileReaderStatus struct {
	// INSERT ADDITIONAL STATUS FIELD - define observed state of cluster
	// Important: Run "make" to regenerate code after modifying this file

	// Content of the file
	Content string `json:"content,omitempty"`

	// Timestamp of last successful read
	LastReadTime metav1.Time `json:"lastReadTime,omitempty"`

	// Error message if reading failed
	Error string `json:"error,omitempty"`

	// Current phase of the resource
	// +kubebuilder:validation:Enum=Processing;Ready;Failed
	Phase string `json:"phase,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status

// FileReader is the Schema for the filereaders API.
type FileReader struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   FileReaderSpec   `json:"spec,omitempty"`
	Status FileReaderStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// FileReaderList contains a list of FileReader.
type FileReaderList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []FileReader `json:"items"`
}

func init() {
	SchemeBuilder.Register(&FileReader{}, &FileReaderList{})
}
