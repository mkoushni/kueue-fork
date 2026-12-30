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
	"testing"

	spark "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/constants"
	podconstants "sigs.k8s.io/kueue/pkg/controller/jobs/pod/constants"
	utilpod "sigs.k8s.io/kueue/pkg/util/pod"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
)

func TestSparkConnectPodGating(t *testing.T) {
	cases := map[string]struct {
		executor     bool
		change       func(*spark.SparkConnect, *corev1.Pod, *corev1.Pod, *kueue.Workload)
		missingWL    bool
		ungate       bool
		keepTopology bool
		retry        bool
	}{
		"server with admitted parent":   {ungate: true},
		"executor with admitted parent": {executor: true, ungate: true},
		"only remove the non-topology gate with topology assignment": {
			executor: true, ungate: true, keepTopology: true,
			change: func(_ *spark.SparkConnect, _, _ *corev1.Pod, w *kueue.Workload) {
				w.Status.Admission.PodSetAssignments[1].TopologyAssignment = &kueue.TopologyAssignment{}
			},
		},
		"parent not admitted": {change: func(_ *spark.SparkConnect, _, _ *corev1.Pod, w *kueue.Workload) { w.Status = kueue.WorkloadStatus{} }, retry: true},
		"parent missing":      {missingWL: true, retry: true},
		"parent inactive":     {change: func(_ *spark.SparkConnect, _, _ *corev1.Pod, w *kueue.Workload) { w.Spec.Active = ptr.To(false) }, retry: true},
		"parent evicted": {change: func(_ *spark.SparkConnect, _, _ *corev1.Pod, w *kueue.Workload) {
			w.Status.Conditions = append(w.Status.Conditions, metav1.Condition{Type: kueue.WorkloadEvicted, Status: metav1.ConditionTrue})
		}, retry: true},
		"assignment for another role": {change: func(_ *spark.SparkConnect, _, _ *corev1.Pod, w *kueue.Workload) {
			w.Status.Admission.PodSetAssignments = w.Status.Admission.PodSetAssignments[1:]
		}},
		"wrong queue":         {change: func(_ *spark.SparkConnect, _, _ *corev1.Pod, w *kueue.Workload) { w.Spec.QueueName = "other" }, retry: true},
		"parent is suspended": {change: func(c *spark.SparkConnect, _, _ *corev1.Pod, _ *kueue.Workload) { c.Spec.Suspend = ptr.To(true) }, retry: true},
		"idle suspension in progress": {change: func(c *spark.SparkConnect, _, _ *corev1.Pod, _ *kueue.Workload) {
			c.Annotations[idleSuspendedAnnotation] = "true"
		}, retry: true},
		"stale SparkConnect UID": {change: func(_ *spark.SparkConnect, p, _ *corev1.Pod, _ *kueue.Workload) {
			p.Annotations[parentUIDAnnotation] = "stale"
		}},
		"server has no owner":       {change: func(_ *spark.SparkConnect, p, _ *corev1.Pod, _ *kueue.Workload) { p.OwnerReferences = nil }},
		"stale executor driver UID": {executor: true, change: func(_ *spark.SparkConnect, p, _ *corev1.Pod, _ *kueue.Workload) { p.OwnerReferences[0].UID = "stale" }},
		"executor driver belongs to a different SparkConnect": {executor: true, change: func(_ *spark.SparkConnect, _, s *corev1.Pod, _ *kueue.Workload) {
			s.OwnerReferences[0].UID = "different"
		}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			conn := testConnect()
			conn.Spec.Suspend = ptr.To(false)
			wl := testAdmission(conn, nil)
			server := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
				Name: conn.Name + "-server", Namespace: conn.Namespace, UID: "server-uid",
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(conn, gvk)},
			}}
			target := server
			role := serverPodSetName
			if tc.executor {
				role = executorPodSetName
				target = &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
					Name: conn.Name + "-exec-1", Namespace: conn.Namespace,
					OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: server.Name, UID: server.UID}},
				}}
			}
			target.Labels = map[string]string{sparkConnectNameLabel: conn.Name, constants.PodSetLabel: role}
			target.Annotations = map[string]string{podconstants.SuspendedByParentAnnotation: FrameworkName, parentUIDAnnotation: string(conn.UID)}
			target.Spec.SchedulingGates = []corev1.PodSchedulingGate{
				{Name: podconstants.SchedulingGateName}, {Name: kueue.TopologySchedulingGate}, {Name: "example.com/independent"},
			}
			if tc.change != nil {
				tc.change(conn, target, server, wl)
			}
			objects := []client.Object{conn, target}
			if tc.executor {
				objects = append(objects, server)
			}
			if !tc.missingWL {
				objects = append(objects, wl)
			}
			cl := utiltesting.NewClientBuilder(spark.AddToScheme).WithObjects(objects...).Build()
			r := &podReconciler{client: cl, reader: cl}
			result, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(target)})
			if err != nil {
				t.Fatal(err)
			}
			if got := result.RequeueAfter > 0; got != tc.retry {
				t.Errorf("retry=%t, want %t", got, tc.retry)
			}
			got := &corev1.Pod{}
			if err := cl.Get(ctx, client.ObjectKeyFromObject(target), got); err != nil {
				t.Fatal(err)
			}
			if utilpod.HasGate(got, podconstants.SchedulingGateName) == tc.ungate ||
				utilpod.HasGate(got, kueue.TopologySchedulingGate) != (!tc.ungate || tc.keepTopology) ||
				!utilpod.HasGate(got, "example.com/independent") {
				t.Errorf("unexpected scheduling gates: %v", got.Spec.SchedulingGates)
			}
			var wls kueue.WorkloadList
			if err := cl.List(ctx, &wls); err != nil {
				t.Fatal(err)
			}
			want := 1
			if tc.missingWL {
				want = 0
			}
			if len(wls.Items) != want {
				t.Errorf("child Pod created a separate Workload: %v", wls.Items)
			}
		})
	}
}
