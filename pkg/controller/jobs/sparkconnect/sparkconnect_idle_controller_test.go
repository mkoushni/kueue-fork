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
	"testing"
	"time"

	spark "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	sparkcommon "github.com/kubeflow/spark-operator/v2/pkg/common"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
)

func TestIdleSuspension(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	cases := map[string]struct {
		change       func(*spark.SparkConnect, *idleStatus, *corev1.Pod, *kueue.Workload)
		omitWorkload bool
		suspend      bool
		requeue      time.Duration
	}{
		"idle without any prior RPC after fresh heartbeat": {suspend: true},
		"idle after previous RPC": {suspend: true, change: func(_ *spark.SparkConnect, s *idleStatus, _ *corev1.Pod, _ *kueue.Workload) {
			s.LastActivity = ptr.To(metav1.NewTime(now.Add(-16 * time.Minute)))
			s.Source = spark.SessionActivitySourceConnectProxy
			s.Conditions[1].Status = metav1.ConditionTrue
		}},
		"not idle after recent RPC": {requeue: 14 * time.Minute, change: func(_ *spark.SparkConnect, s *idleStatus, _ *corev1.Pod, _ *kueue.Workload) {
			s.LastActivity = ptr.To(metav1.NewTime(now.Add(-time.Minute)))
			s.Source = spark.SessionActivitySourceConnectProxy
			s.Conditions[1].Status = metav1.ConditionTrue
		}},
		"in-flight RPC is visible on Pod before status projection": {requeue: 15 * time.Minute, change: func(_ *spark.SparkConnect, _ *idleStatus, p *corev1.Pod, _ *kueue.Workload) {
			p.Annotations[sparkcommon.AnnotationLastSessionActivity] = now.Format(time.RFC3339)
		}},
		"newly Ready Pod starts fresh idle window": {requeue: 14 * time.Minute, change: func(_ *spark.SparkConnect, _ *idleStatus, p *corev1.Pod, _ *kueue.Workload) {
			p.Status.Conditions[0].LastTransitionTime = metav1.NewTime(now.Add(-time.Minute))
		}},
		"different server Pod UID": {change: func(_ *spark.SparkConnect, _ *idleStatus, p *corev1.Pod, _ *kueue.Workload) { p.UID = "replacement" }},
		"no heartbeat on pre-751 CRD": {change: func(_ *spark.SparkConnect, s *idleStatus, _ *corev1.Pod, _ *kueue.Workload) {
			s.PodUID = ""
			s.ReporterTime = nil
		}},
		"stale reporter status": {change: func(_ *spark.SparkConnect, s *idleStatus, _ *corev1.Pod, _ *kueue.Workload) {
			s.ReporterTime = ptr.To(metav1.NewTime(now.Add(-reporterMaxAge)))
		}},
		"future reporter status": {change: func(_ *spark.SparkConnect, s *idleStatus, _ *corev1.Pod, _ *kueue.Workload) {
			s.ReporterTime = ptr.To(metav1.NewTime(now.Add(time.Minute)))
		}},
		"proxy disabled": {change: func(_ *spark.SparkConnect, s *idleStatus, _ *corev1.Pod, _ *kueue.Workload) {
			s.Conditions = s.Conditions[:1]
		}},
		"heartbeat predates idle deadline": {change: func(_ *spark.SparkConnect, s *idleStatus, p *corev1.Pod, _ *kueue.Workload) {
			s.Conditions[0].LastTransitionTime = metav1.NewTime(now.Add(-15 * time.Minute))
			p.Annotations[reporterAnnotation] = now.Add(-time.Second).Format(time.RFC3339)
		}},
		"stale Pod heartbeat": {change: func(_ *spark.SparkConnect, _ *idleStatus, p *corev1.Pod, _ *kueue.Workload) {
			p.Annotations[reporterAnnotation] = now.Add(-time.Minute).Format(time.RFC3339)
		}},
		"unreadable Pod activity": {change: func(_ *spark.SparkConnect, _ *idleStatus, p *corev1.Pod, _ *kueue.Workload) {
			p.Annotations[sparkcommon.AnnotationLastSessionActivity] = "malformed"
		}},
		"Pod not Ready": {change: func(_ *spark.SparkConnect, _ *idleStatus, p *corev1.Pod, _ *kueue.Workload) {
			p.Status.Conditions[0].Status = corev1.ConditionFalse
		}},
		"different Pod owner": {change: func(_ *spark.SparkConnect, _ *idleStatus, p *corev1.Pod, _ *kueue.Workload) {
			p.OwnerReferences[0].UID = "other"
		}},
		"no Workload": {omitWorkload: true},
		"Workload not admitted": {change: func(_ *spark.SparkConnect, _ *idleStatus, _ *corev1.Pod, w *kueue.Workload) {
			w.Status = kueue.WorkloadStatus{}
		}},
		"already suspended": {change: func(c *spark.SparkConnect, _ *idleStatus, _ *corev1.Pod, _ *kueue.Workload) {
			c.Spec.Suspend = ptr.To(true)
		}},
		"unmanaged": {change: func(c *spark.SparkConnect, _ *idleStatus, _ *corev1.Pod, _ *kueue.Workload) { c.Labels = nil }},
		"short timeout waits for safe minimum": {requeue: 20 * time.Second, change: func(c *spark.SparkConnect, s *idleStatus, p *corev1.Pod, _ *kueue.Workload) {
			c.Annotations[idleTimeoutAnnotation] = "2s"
			ready := metav1.NewTime(now.Add(-10 * time.Second))
			s.Conditions[0].LastTransitionTime = ready
			p.Status.Conditions[0].LastTransitionTime = ready
		}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			conn, status, pod, wl := idleFixture(now)
			if tc.change != nil {
				tc.change(conn, &status, pod, wl)
			}
			raw := idleObject(t, conn, status)
			objs := []client.Object{raw, pod}
			if !tc.omitWorkload {
				objs = append(objs, wl)
			}
			cl := utiltesting.NewClientBuilder().WithObjects(objs...).Build()
			recorder := &utiltesting.EventRecorder{}
			r := &idleReconciler{client: cl, reader: cl, clock: clocktesting.NewFakeClock(now), recorder: recorder}
			key := client.ObjectKeyFromObject(raw)
			result, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: key})
			if err != nil {
				t.Fatal(err)
			}
			if result.RequeueAfter != tc.requeue {
				t.Errorf("RequeueAfter=%v, want %v", result.RequeueAfter, tc.requeue)
			}
			if err := cl.Get(t.Context(), key, raw); err != nil {
				t.Fatal(err)
			}
			suspended, _, err := unstructured.NestedBool(raw.Object, "spec", "suspend")
			if err != nil {
				t.Fatal(err)
			}
			if suspended != (tc.suspend || ptr.Deref(conn.Spec.Suspend, false)) ||
				(raw.GetAnnotations()[idleSuspendedAnnotation] == "true") != tc.suspend {
				t.Errorf("spec.suspend=%t annotations=%v, want idle decision %t", suspended, raw.GetAnnotations(), tc.suspend)
			}
			if got := len(recorder.RecordedEvents); (got == 1) != tc.suspend {
				t.Errorf("recorded events=%d, want one only on suspension", got)
			}
		})
	}
}

func TestIdleSuspensionReevaluatesConcurrentActivity(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	conn, status, pod, wl := idleFixture(now)
	raw := idleObject(t, conn, status)
	key := client.ObjectKeyFromObject(raw)
	cl := utiltesting.NewClientBuilder().WithObjects(raw, pod, wl).
		WithInterceptorFuncs(interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, o client.Object, patch client.Patch, opts ...client.PatchOption) error {
			latest := &unstructured.Unstructured{}
			latest.SetGroupVersionKind(gvk)
			if err := c.Get(ctx, key, latest); err != nil {
				return err
			}
			if err := unstructured.SetNestedField(latest.Object, now.Format(time.RFC3339), "status", "lastSessionActivityTime"); err != nil {
				return err
			}
			if err := c.Update(ctx, latest); err != nil {
				return err
			}
			return c.Patch(ctx, o, patch, opts...)
		}}).Build()
	recorder := &utiltesting.EventRecorder{}
	r := &idleReconciler{client: cl, reader: cl, clock: clocktesting.NewFakeClock(now), recorder: recorder}
	result, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
	if err != nil || result.RequeueAfter <= 0 {
		t.Fatalf("wanted retry after activity update, got %v, %v", result, err)
	}
	if err := cl.Get(ctx, key, raw); err != nil {
		t.Fatal(err)
	}
	if raw.GetAnnotations()[idleSuspendedAnnotation] != "" || len(recorder.RecordedEvents) > 0 {
		t.Fatal("stale idle decision patched SparkConnect")
	}
}

func idleFixture(now time.Time) (*spark.SparkConnect, idleStatus, *corev1.Pod, *kueue.Workload) {
	conn := testConnect()
	conn.Spec.Suspend = ptr.To(false)
	ready := metav1.NewTime(now.Add(-time.Hour))
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: conn.Name + "-server", Namespace: conn.Namespace, UID: "server-uid",
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(conn, gvk)},
		Annotations:     map[string]string{reporterAnnotation: now.Format(time.RFC3339)},
	}, Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: ready}}}}
	status := idleStatus{
		State: spark.SparkConnectStateReady, Server: spark.SparkConnectServerStatus{PodName: pod.Name}, PodUID: string(pod.UID),
		ReporterTime: ptr.To(metav1.NewTime(now)),
		Conditions: []metav1.Condition{
			{Type: string(spark.SparkConnectConditionServerPodReady), Status: metav1.ConditionTrue, LastTransitionTime: ready},
			{Type: string(spark.SparkConnectConditionSessionActivityReporting), Status: metav1.ConditionUnknown},
		},
	}
	return conn, status, pod, testAdmission(conn, nil)
}

func idleObject(t *testing.T, conn *spark.SparkConnect, status idleStatus) *unstructured.Unstructured {
	t.Helper()
	obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(conn)
	if err != nil {
		t.Fatal(err)
	}
	asMap, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&status)
	if err != nil {
		t.Fatal(err)
	}
	obj["status"] = asMap
	raw := &unstructured.Unstructured{Object: obj}
	raw.SetGroupVersionKind(gvk)
	return raw
}
