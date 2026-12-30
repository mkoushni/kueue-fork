/*
Copyright The Kubernetes Authors.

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

package sparkconnect

import (
	"context"
	"slices"
	"time"

	sparkv1alpha1 "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	podconstants "sigs.k8s.io/kueue/pkg/controller/jobs/pod/constants"
	utilpod "sigs.k8s.io/kueue/pkg/util/pod"
	"sigs.k8s.io/kueue/pkg/workload"
)

type podReconciler struct {
	client client.Client
	reader client.Reader
}

func newPodReconciler(_ context.Context, c client.Client, _ client.FieldIndexer, _ events.EventRecorder, _ ...jobframework.Option) (jobframework.JobReconcilerInterface, error) {
	return &podReconciler{client: c}, nil
}

func (r *podReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.reader = mgr.GetAPIReader()
	return ctrl.NewControllerManagedBy(mgr).
		Named("sparkconnect-pod").
		For(&corev1.Pod{}).
		WithEventFilter(predicate.NewPredicateFuncs(func(obj client.Object) bool {
			return obj.GetAnnotations()[podconstants.SuspendedByParentAnnotation] == FrameworkName
		})).
		Complete(r)
}

func (r *podReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	const retry = 5 * time.Second
	pod := &corev1.Pod{}
	if err := r.client.Get(ctx, req.NamespacedName, pod); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !pod.DeletionTimestamp.IsZero() ||
		pod.Annotations[podconstants.SuspendedByParentAnnotation] != FrameworkName ||
		!utilpod.HasGate(pod, podconstants.SchedulingGateName) {
		return ctrl.Result{}, nil
	}

	name := pod.Labels[sparkConnectNameLabel]
	parentUID := pod.Annotations[parentUIDAnnotation]
	role := pod.Labels[constants.PodSetLabel]
	if name == "" || parentUID == "" || (role != serverPodSetName && role != executorPodSetName) {
		return ctrl.Result{}, nil
	}
	conn := &sparkv1alpha1.SparkConnect{}
	if err := r.reader.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: name}, conn); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if parentUID != string(conn.UID) || !conn.DeletionTimestamp.IsZero() ||
		(role == serverPodSetName && !metav1.IsControlledBy(pod, conn)) {
		return ctrl.Result{}, nil
	}
	if role == executorPodSetName {
		// Spark uses the driver Pod as the executor owner in Kubernetes client mode.
		server := &corev1.Pod{}
		if err := r.reader.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: conn.Name + "-server"}, server); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		if !server.DeletionTimestamp.IsZero() || !metav1.IsControlledBy(server, conn) ||
			!slices.ContainsFunc(pod.OwnerReferences, func(ref metav1.OwnerReference) bool {
				return ref.APIVersion == "v1" && ref.Kind == "Pod" && ref.Name == server.Name && ref.UID == server.UID
			}) {
			return ctrl.Result{}, nil
		}
	}
	if ptr.Deref(conn.Spec.Suspend, false) || conn.Annotations[idleSuspendedAnnotation] == "true" {
		return ctrl.Result{RequeueAfter: retry}, nil
	}

	wl := &kueue.Workload{}
	if err := r.reader.Get(ctx, workloadKey(conn), wl); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{RequeueAfter: retry}, nil
		}
		return ctrl.Result{}, err
	}
	if !isAdmittedForStart(conn, wl) {
		return ctrl.Result{RequeueAfter: retry}, nil
	}
	for _, assignment := range wl.Status.Admission.PodSetAssignments {
		if string(assignment.Name) != role {
			continue
		}
		before := pod.DeepCopy()
		utilpod.Ungate(pod, podconstants.SchedulingGateName)
		if assignment.TopologyAssignment == nil {
			utilpod.Ungate(pod, kueue.TopologySchedulingGate)
		}
		return ctrl.Result{}, client.IgnoreNotFound(r.client.Patch(ctx, pod, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})))
	}
	return ctrl.Result{}, nil
}

func workloadKey(conn *sparkv1alpha1.SparkConnect) client.ObjectKey {
	return client.ObjectKey{Namespace: conn.Namespace, Name: GetWorkloadNameForSparkConnect(conn.Name, conn.UID)}
}

func isAdmittedForStart(conn *sparkv1alpha1.SparkConnect, wl *kueue.Workload) bool {
	return metav1.IsControlledBy(wl, conn) &&
		wl.DeletionTimestamp.IsZero() &&
		wl.Spec.QueueName == jobframework.QueueNameForObject(conn) &&
		workload.IsActive(wl) && workload.IsAdmitted(wl) &&
		!workload.IsEvicted(wl) && !workload.IsFinished(wl) &&
		workload.HasQuotaReservation(wl) && wl.Status.Admission != nil
}
