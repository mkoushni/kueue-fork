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
	"fmt"
	"slices"
	"time"

	sparkv1alpha1 "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	sparkcommon "github.com/kubeflow/spark-operator/v2/pkg/common"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
)

const (
	// C1 reports every five seconds by default. Allow missed reports and
	// status propagation before treating the signal as unavailable.
	reporterMaxAge     = 30 * time.Second
	reporterAnnotation = "sparkoperator.k8s.io/session-activity-reporter"
)

type idleReconciler struct {
	client   client.Client
	reader   client.Reader
	recorder events.EventRecorder
	clock    clock.Clock
}

// Read the RHAIGW-751 status contract directly until C1 publishes it on a
// dependency baseline compatible with Kueue 0.18. The currently pinned
// SparkConnect Go type would discard the reporter time and Pod UID.
type idleStatus struct {
	State        sparkv1alpha1.SparkConnectState        `json:"state"`
	Server       sparkv1alpha1.SparkConnectServerStatus `json:"server"`
	Conditions   []metav1.Condition                     `json:"conditions"`
	LastActivity *metav1.Time                           `json:"lastSessionActivityTime"`
	Source       string                                 `json:"sessionActivitySource"`
	PodUID       string                                 `json:"sessionActivityServerPodUID"`
	ReporterTime *metav1.Time                           `json:"sessionActivityReporterTime"`
}

func newIdleReconciler(_ context.Context, c client.Client, _ client.FieldIndexer, recorder events.EventRecorder, opts ...jobframework.Option) (jobframework.JobReconcilerInterface, error) {
	return &idleReconciler{client: c, recorder: recorder, clock: jobframework.ProcessOptions(opts...).Clock}, nil
}

func (r *idleReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.reader = mgr.GetAPIReader()
	return ctrl.NewControllerManagedBy(mgr).Named("sparkconnect-idle").For(&sparkv1alpha1.SparkConnect{}).Complete(r)
}

func (r *idleReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	conn := &unstructured.Unstructured{}
	conn.SetGroupVersionKind(gvk)
	if err := r.reader.Get(ctx, req.NamespacedName, conn); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if conn.GetDeletionTimestamp() != nil || jobframework.QueueNameForObject(conn) == "" || conn.GetAnnotations()[idleSuspendedAnnotation] == "true" {
		return ctrl.Result{}, nil
	}
	suspended, _, err := unstructured.NestedBool(conn.Object, "spec", "suspend")
	if err != nil || suspended {
		return ctrl.Result{}, err
	}
	timeout, err := parseIdleTimeout(conn.GetAnnotations()[idleTimeoutAnnotation])
	if err != nil {
		// Objects created before the C2 validating webhook can lack a policy.
		return ctrl.Result{}, nil
	}
	raw, found, err := unstructured.NestedMap(conn.Object, "status")
	if err != nil || !found {
		return ctrl.Result{}, err
	}
	var status idleStatus
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &status); err != nil {
		return ctrl.Result{}, fmt.Errorf("decode SparkConnect activity status: %w", err)
	}
	if status.State != sparkv1alpha1.SparkConnectStateReady || status.Server.PodName == "" || status.PodUID == "" || status.ReporterTime == nil {
		return ctrl.Result{}, nil
	}
	ready := apimeta.FindStatusCondition(status.Conditions, string(sparkv1alpha1.SparkConnectConditionServerPodReady))
	reporting := apimeta.FindStatusCondition(status.Conditions, string(sparkv1alpha1.SparkConnectConditionSessionActivityReporting))
	if ready == nil || ready.Status != metav1.ConditionTrue || reporting == nil ||
		(reporting.Status != metav1.ConditionTrue && reporting.Status != metav1.ConditionUnknown) {
		return ctrl.Result{}, nil
	}
	now := r.clock.Now()
	if !freshReporter(now, status.ReporterTime.Time) || ready.LastTransitionTime.IsZero() || ready.LastTransitionTime.After(now) {
		return ctrl.Result{}, nil
	}
	idleSince := ready.LastTransitionTime.Time
	if status.LastActivity != nil {
		if status.LastActivity.IsZero() || status.LastActivity.After(now) || status.Source != sparkv1alpha1.SessionActivitySourceConnectProxy {
			return ctrl.Result{}, nil
		}
		if status.LastActivity.After(idleSince) {
			idleSince = status.LastActivity.Time
		}
	} else if reporting.Status == metav1.ConditionTrue {
		return ctrl.Result{}, nil
	}
	// Hold short policies for at least the reporter freshness window so an
	// in-flight RPC has time to appear in the activity report.
	timeout = max(timeout, reporterMaxAge)
	if remaining := idleSince.Add(timeout).Sub(now); remaining > 0 {
		return ctrl.Result{RequeueAfter: remaining}, nil
	}

	wl := &kueue.Workload{}
	if err := r.reader.Get(ctx, workloadKey(conn), wl); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !isAdmittedForStart(conn, wl) {
		return ctrl.Result{}, nil
	}

	pod := &corev1.Pod{}
	if err := r.reader.Get(ctx, client.ObjectKey{Namespace: conn.GetNamespace(), Name: status.Server.PodName}, pod); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if string(pod.UID) != status.PodUID || !metav1.IsControlledBy(pod, conn) || !pod.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	// The Pod's Ready transition and proxy report can be newer than the
	// projection on SparkConnect status. Check both before suspending.
	readyIndex := slices.IndexFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool { return c.Type == corev1.PodReady })
	if readyIndex < 0 {
		return ctrl.Result{}, nil
	}
	podReady := pod.Status.Conditions[readyIndex]
	if podReady.Status != corev1.ConditionTrue || podReady.LastTransitionTime.IsZero() || podReady.LastTransitionTime.After(now) {
		return ctrl.Result{}, nil
	}
	if podReady.LastTransitionTime.After(idleSince) {
		idleSince = podReady.LastTransitionTime.Time
	}
	podHeartbeat, err := time.Parse(time.RFC3339Nano, pod.Annotations[reporterAnnotation])
	if err != nil || !freshReporter(now, podHeartbeat) {
		return ctrl.Result{}, nil
	}
	if rawActivity := pod.Annotations[sparkcommon.AnnotationLastSessionActivity]; rawActivity != "" {
		observed, err := time.Parse(time.RFC3339Nano, rawActivity)
		if err != nil || observed.After(now) {
			return ctrl.Result{}, nil
		}
		if observed.After(idleSince) {
			idleSince = observed
		}
	}
	if remaining := idleSince.Add(timeout).Sub(now); remaining > 0 {
		return ctrl.Result{RequeueAfter: remaining}, nil
	}

	// Wait for a successful report at or after the deadline. Each C1
	// heartbeat carries any pending RPC activity in the same Pod patch.
	if podHeartbeat.Before(idleSince.Add(timeout)) {
		return ctrl.Result{}, nil
	}

	before := conn.DeepCopy()
	annotations := conn.GetAnnotations()
	annotations[idleSuspendedAnnotation] = "true"
	conn.SetAnnotations(annotations)
	if err := unstructured.SetNestedField(conn.Object, true, "spec", "suspend"); err != nil {
		return ctrl.Result{}, err
	}
	// Any intervening activity status update invalidates this idle decision.
	if err := r.client.Patch(ctx, conn, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	r.recorder.Eventf(conn, nil, corev1.EventTypeNormal, "SparkConnectIdleSuspensionRequested", "SuspendIdleSparkConnect", "Requested suspension after %s without Spark Connect RPC activity", timeout)
	return ctrl.Result{}, nil
}

func freshReporter(now, reported time.Time) bool {
	age := now.Sub(reported)
	return age >= 0 && age < reporterMaxAge
}

func parseIdleTimeout(value string) (time.Duration, error) {
	if value == "" {
		return 0, fmt.Errorf("a positive duration is required")
	}
	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("must be a valid duration such as 15m: %w", err)
	}
	if duration <= 0 {
		return 0, fmt.Errorf("must be positive")
	}
	return duration, nil
}
