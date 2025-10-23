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

package controller

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"reflect"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	filev1alpha1 "github.com/example/file-reader-operator/api/v1alpha1"
)

const fileReaderFinalizer = "filereader.cleanup.finalizers.example.com"

// FileReaderReconciler reconciles a FileReader object
type FileReaderReconciler struct {
	client.Client
	Scheme    *runtime.Scheme
	Clientset *kubernetes.Clientset
}

// +kubebuilder:rbac:groups=file.example.com,resources=filereaders,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=file.example.com,resources=filereaders/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=file.example.com,resources=filereaders/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=pods;pods/log;persistentvolumeclaims,verbs=get;list;watch;create;update;patch;delete

func (r *FileReaderReconciler) updateStatusWithError(ctx context.Context, req ctrl.Request, fr *filev1alpha1.FileReader, err error) (ctrl.Result, error) {
	log := log.FromContext(ctx)

	fr.Status.Error = err.Error()
	fr.Status.Phase = "Failed"
	fr.Status.LastReadTime = metav1.Now()

	updateErr := r.Status().Update(ctx, fr)
	if updateErr != nil {
		if apierrors.IsConflict(updateErr) {
			// Re-fetch the latest version and retry
			var latestFR filev1alpha1.FileReader
			if getErr := r.Get(ctx, req.NamespacedName, &latestFR); getErr != nil {
				log.Error(getErr, "ailed to retrieve latest cr version", "FileReader", fr.Name)
				return ctrl.Result{}, fmt.Errorf("failed to retrieve latest cr version: %v (original error: %v)", getErr, err)
			}
			latestFR.Status = fr.Status
			updateErr = r.Status().Update(ctx, &latestFR)
			if updateErr == nil {
				return ctrl.Result{}, err
			}
		}
		log.Error(updateErr, "Failed to update status with error", "FileReader", fr.Name)
		return ctrl.Result{}, fmt.Errorf("status update failed: %v (original error: %v)", updateErr, err)
	}

	return ctrl.Result{}, err
}

func (r *FileReaderReconciler) createOrUpdatePod(ctx context.Context, desiredPod *corev1.Pod) error {
	log := log.FromContext(ctx)

	// Try to create or update the Pod
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, desiredPod, func() error {
		// mutate pod spec here if needed
		return nil
	})
	if err != nil {
		log.Error(err, "Failed to create or update Pod", "Pod", desiredPod.Name)
		return err
	}

	log.Info("Successfully created or updated Pod", "Pod", desiredPod.Name)
	return nil
}

func generateReaderPod(fr filev1alpha1.FileReader) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fr.Name + "-pod",
			Namespace: fr.Namespace,
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Volumes: []corev1.Volume{
				{
					Name: "file-volume",
					VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
							ClaimName: fr.Name + "-pvc",
						},
					},
				},
			},
			Containers: []corev1.Container{
				{
					Name:  "reader",
					Image: "busybox",
					Command: []string{
						"sh", "-c", fmt.Sprintf("cat %s/%s", fr.Spec.StoragePath, fr.Spec.FileName),
					},
					VolumeMounts: []corev1.VolumeMount{
						{
							Name:      "file-volume",
							MountPath: fr.Spec.StoragePath,
						},
					},
				},
			},
		},
	}
}

func (r *FileReaderReconciler) createOrUpdatePVC(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (ctrl.Result, error) {
	log := log.FromContext(ctx)
	res := ctrl.Result{}
	var existingPVC corev1.PersistentVolumeClaim

	err := r.Get(ctx, client.ObjectKey{Name: pvc.Name, Namespace: pvc.Namespace}, &existingPVC)
	if apierrors.IsNotFound(err) {
		log.Info("Creating new PVC", "PVC", pvc.Name)
		return res, r.Create(ctx, pvc)
	} else if err != nil {
		log.Error(err, "Failed to get PVC", "PVC", pvc.Name)
		return res, err
	}

	// If PVC is being deleted, wait for deletion to complete before recreating
	if existingPVC.DeletionTimestamp != nil {
		log.Info("PVC is being deleted, will retry after a short delay", "PVC", pvc.Name)
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	switch existingPVC.Status.Phase {
	case corev1.ClaimPending:
		if !reflect.DeepEqual(existingPVC.Spec, pvc.Spec) {
			log.Info("Deleting Pending PVC to recreate with new spec", "PVC", pvc.Name)
			if err := r.Delete(ctx, &existingPVC); err != nil {
				return res, err
			}
			// Do NOT create immediately; wait for next reconcile
			return ctrl.Result{Requeue: true}, nil
		}
		log.Info("Pending PVC spec matches, no action needed", "PVC", pvc.Name)
	case corev1.ClaimBound:
		oldSize := existingPVC.Spec.Resources.Requests[corev1.ResourceStorage]
		newSize := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
		if newSize.Cmp(oldSize) > 0 {
			existingPVC.Spec.Resources.Requests[corev1.ResourceStorage] = newSize
			err := r.Update(ctx, &existingPVC)
			if err != nil {
				log.Error(err, "Failed to resize bound PVC", "PVC", existingPVC.Name)
				return res, err
			}
			log.Info("Resized bound PVC", "PVC", existingPVC.Name, "oldSize", oldSize.String(), "newSize", newSize.String())
		} else {
			log.Info("No resize needed or shrinking not allowed", "PVC", existingPVC.Name)
		}
	}
	return res, nil
}

/**
 * @brief Generate a PersistentVolumeClaim (PVC) for the given FileReader resource.
 * The PVC is used to provide storage for the file to be read.
 * @param fr The FileReader resource.
 * @return *corev1.PersistentVolumeClaim The generated PVC object.
 */
func generatePVC(fr filev1alpha1.FileReader) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fr.Name + "-pvc",
			Namespace: fr.Namespace,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{
				corev1.ReadWriteOnce,
			},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse(fr.Spec.StorageSize),
				},
			},
		},
	}
}

func (r *FileReaderReconciler) getPodLogs(ctx context.Context, podName, namespace string) (string, error) {
	podLogOpts := corev1.PodLogOptions{}
	req := r.Clientset.CoreV1().Pods(namespace).GetLogs(podName, &podLogOpts)
	podLogs, err := req.Stream(ctx)
	if err != nil {
		return "", err
	}
	defer podLogs.Close()

	buf := new(bytes.Buffer)
	_, err = io.Copy(buf, podLogs)
	return buf.String(), err
}

/**
 * @brief Cleans up resources (Pod and PVC) associated with the FileReader resource and removes the finalizer.
 * @param ctx The context for the operation.
 * @param fr The FileReader resource being deleted.
 * @return ctrl.Result The result of the cleanup operation.
 * @return error Any error encountered during cleanup.
 */
func (r *FileReaderReconciler) cleanupResources(ctx context.Context, fr *filev1alpha1.FileReader) (ctrl.Result, error) {
	log := log.FromContext(ctx)
	log.Info("FileReader is being deleted, cleaning up resources", "FileReader", fr.Name)

	// Delete the Pod
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: fr.Name + "-pod", Namespace: fr.Namespace}}
	if err := r.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
		log.Error(err, "Failed to delete Pod", "Pod", pod.Name)
		return ctrl.Result{}, err
	}

	// Delete the PVC
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: fr.Name + "-pvc", Namespace: fr.Namespace}}
	if err := r.Delete(ctx, pvc); err != nil && !apierrors.IsNotFound(err) {
		log.Error(err, "Failed to delete PVC", "PVC", pvc.Name)
		return ctrl.Result{}, err
	}

	// Remove the finalizer
	controllerutil.RemoveFinalizer(fr, fileReaderFinalizer)
	if err := r.Update(ctx, fr); err != nil {
		log.Error(err, "Failed to remove finalizer", "FileReader", fr.Name)
		return ctrl.Result{}, err
	}

	log.Info("Cleanup complete, finalizer removed", "FileReader", fr.Name)
	return ctrl.Result{}, nil
}

func (r *FileReaderReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := log.FromContext(ctx)
	log.Info("Reconciling FileReader", "FileReader", req.NamespacedName)

	// Load the FileReader resource
	var fr filev1alpha1.FileReader
	if err := r.Get(ctx, req.NamespacedName, &fr); err != nil {
		if apierrors.IsNotFound(err) {
			log.Info("FileReader resource not found. Ignoring since object must be deleted.", "FileReader", req.NamespacedName)
			return ctrl.Result{}, nil
		}
		log.Error(err, "Failed to get FileReader", "FileReader", req.NamespacedName)
		return ctrl.Result{}, err
	}

	// Handle deletion detection
	if !fr.ObjectMeta.DeletionTimestamp.IsZero() {
		return r.cleanupResources(ctx, &fr)
	}

	// Add finalizer if not present
	if !controllerutil.ContainsFinalizer(&fr, fileReaderFinalizer) {
		controllerutil.AddFinalizer(&fr, fileReaderFinalizer)
		if err := r.Update(ctx, &fr); err != nil {
			log.Error(err, "Failed to add finalizer", "FileReader", fr.Name)
			return ctrl.Result{}, err
		}
		log.Info("Finalizer added", "FileReader", fr.Name)
		return ctrl.Result{Requeue: true}, nil
	}

	// Step 1: Create or update the PersistentVolumeClaim (PVC)
	pvc := generatePVC(fr)
	res, err := r.createOrUpdatePVC(ctx, pvc)
	if err != nil {
		log.Error(err, "Failed to create or update PVC", "PVC", pvc.Name)
		return r.updateStatusWithError(ctx, req, &fr, err)
	}

	if res.RequeueAfter > 0 {
		log.Info("PVC not ready yet, requeuing", "PVC", pvc.Name)
		return res, nil
	}
	log.Info("Successfully created or updated PVC", "PVC", pvc.Name)

	// Step 2: Create or update the Pod
	pod := generateReaderPod(fr)
	if err := r.createOrUpdatePod(ctx, pod); err != nil {
		log.Error(err, "Failed to create or update Pod", "Pod", pod.Name)
		return r.updateStatusWithError(ctx, req, &fr, err)
	}
	log.Info("Successfully created or updated Pod", "Pod", pod.Name)

	// Step 3: Check Pod status
	var podStatus corev1.Pod
	if err := r.Get(ctx, types.NamespacedName{Name: pod.Name, Namespace: pod.Namespace}, &podStatus); err != nil {
		return r.updateStatusWithError(ctx, req, &fr, err)
	}

	log.Info("Got Pod's status", "FileReader", req.NamespacedName, "Pod", pod.Name, "Status", podStatus.Status.Phase)

	if podStatus.Status.Phase != corev1.PodSucceeded {
		fr.Status.Phase = "Processing"
		return ctrl.Result{RequeueAfter: time.Second * 5}, r.Status().Update(ctx, &fr)
	}

	// Step 4: Get logs from Pod
	logs, err := r.getPodLogs(ctx, pod.Name, pod.Namespace)
	if err != nil {
		log.Error(err, "Failed to read logs", "Pod", pod.Name)
		return r.updateStatusWithError(ctx, req, &fr, err)
	}

	log.Info("Got Pod's logs", "FileReader", req.NamespacedName, "Pod", pod.Name, "Logs", logs)

	// Step 5: Update status
	fr.Status.Content = logs
	fr.Status.LastReadTime = metav1.Now()
	fr.Status.Error = ""
	fr.Status.Phase = "Ready"
	err = r.Status().Update(ctx, &fr)
	if err != nil {
		return r.updateStatusWithError(ctx, req, &fr, err)
	}

	log.Info("Reconciliation complete", "FileReader", req.NamespacedName)

	return ctrl.Result{}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *FileReaderReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&filev1alpha1.FileReader{}).
		Named("filereader").
		Complete(r)
}
