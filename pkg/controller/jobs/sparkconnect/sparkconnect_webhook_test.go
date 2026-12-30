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
	"strings"
	"testing"

	spark "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	qcache "sigs.k8s.io/kueue/pkg/cache/queue"
	jobconstants "sigs.k8s.io/kueue/pkg/controller/constants"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
)

func TestSparkConnectValidateCreate(t *testing.T) {
	cases := map[string]struct {
		update func(*spark.SparkConnect)
		field  string
	}{
		"valid fixed": {},
		"valid dynamic": {update: func(c *spark.SparkConnect) {
			c.Spec.DynamicAllocation = &spark.DynamicAllocation{Enabled: true, MaxExecutors: ptr.To[int32](4)}
		}},
		"unmanaged":             {update: func(c *spark.SparkConnect) { c.Labels = nil; c.Annotations = nil; c.Spec.Server.CoreRequest = nil }},
		"no timeout":            {func(c *spark.SparkConnect) { delete(c.Annotations, idleTimeoutAnnotation) }, idleTimeoutAnnotation},
		"bad timeout":           {func(c *spark.SparkConnect) { c.Annotations[idleTimeoutAnnotation] = "15" }, idleTimeoutAnnotation},
		"zero timeout":          {func(c *spark.SparkConnect) { c.Annotations[idleTimeoutAnnotation] = "0s" }, idleTimeoutAnnotation},
		"no server request":     {func(c *spark.SparkConnect) { c.Spec.Server.CoreRequest = nil }, "spec.server.coreRequest"},
		"zero executor request": {func(c *spark.SparkConnect) { zero := resource.MustParse("0"); c.Spec.Executor.CoreRequest = &zero }, "spec.executor.coreRequest"},
		"no server memory":      {func(c *spark.SparkConnect) { c.Spec.Server.Memory = nil }, "spec.server.memory"},
		"negative timeout": {func(c *spark.SparkConnect) {
			c.Annotations[idleTimeoutAnnotation] = "-1m"
		}, idleTimeoutAnnotation},
		"invalid server memory": {func(c *spark.SparkConnect) {
			c.Spec.Server.Memory = ptr.To("many")
		}, "spec.server.memory"},
		"executor template memory": {update: func(c *spark.SparkConnect) {
			c.Spec.Executor.Memory = nil
			c.Spec.Executor.Template = &corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{
				{Name: sparkExecutorContainerName, Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")},
				}},
			}}}
		}},
		"executor sparkConf memory": {update: func(c *spark.SparkConnect) {
			c.Spec.Executor.Memory = nil
			c.Spec.SparkConf = map[string]string{"spark.executor.memory": "2g"}
		}},
		"off heap without size": {func(c *spark.SparkConnect) {
			c.Spec.SparkConf = map[string]string{"spark.memory.offHeap.enabled": "true"}
		}, "spark.memory.offHeap.size"},
		"invalid executor overhead factor": {func(c *spark.SparkConnect) {
			c.Spec.SparkConf = map[string]string{"spark.executor.memoryOverheadFactor": "-1"}
		}, "spark.executor.memoryOverheadFactor"},
		"unexpected opt-in value": {func(c *spark.SparkConnect) {
			c.Annotations[preemptibleAnnotation] = "yes"
		}, preemptibleAnnotation},
		"no executor instances": {func(c *spark.SparkConnect) { c.Spec.Executor.Instances = nil }, "spec.executor.instances"},
		"bad dynamic enabled flag": {func(c *spark.SparkConnect) {
			c.Spec.SparkConf = map[string]string{"spark.dynamicAllocation.enabled": "maybe"}
		}, "spark.dynamicAllocation.enabled"},
		"unbounded API dynamic": {func(c *spark.SparkConnect) { c.Spec.DynamicAllocation = &spark.DynamicAllocation{Enabled: true} }, "spec.dynamicAllocation.maxExecutors"},
		"nonpositive API bound": {func(c *spark.SparkConnect) {
			c.Spec.DynamicAllocation = &spark.DynamicAllocation{Enabled: true, MaxExecutors: ptr.To[int32](0)}
		}, "spec.dynamicAllocation.maxExecutors"},
		"unbounded conf dynamic with ignored API bound": {func(c *spark.SparkConnect) {
			c.Spec.DynamicAllocation = &spark.DynamicAllocation{Enabled: false, MaxExecutors: ptr.To[int32](4)}
			c.Spec.SparkConf = map[string]string{"spark.dynamicAllocation.enabled": "true"}
		}, "spec.dynamicAllocation.maxExecutors"},
		"invalid conf bound": {func(c *spark.SparkConnect) {
			c.Spec.SparkConf = map[string]string{"spark.dynamicAllocation.enabled": "true", "spark.dynamicAllocation.maxExecutors": "unbounded"}
		}, "spark.dynamicAllocation.maxExecutors"},
		"invalid off heap flag": {func(c *spark.SparkConnect) {
			c.Spec.SparkConf = map[string]string{"spark.memory.offHeap.enabled": "maybe"}
		}, "spark.memory.offHeap.enabled"},
		"opt-in needs priority class": {func(c *spark.SparkConnect) { c.Annotations[preemptibleAnnotation] = "true" }, jobconstants.WorkloadPriorityClassLabel},
		"opt-in with priority class": {update: func(c *spark.SparkConnect) {
			c.Annotations[preemptibleAnnotation] = "true"
			c.Labels[jobconstants.WorkloadPriorityClassLabel] = "interactive"
		}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			conn := testConnect()
			if tc.update != nil {
				tc.update(conn)
			}
			_, err := (&SparkConnectWebhook{}).ValidateCreate(t.Context(), conn)
			wantErrorField(t, err, tc.field)
		})
	}
}

func TestSparkConnectValidateUpdate(t *testing.T) {
	cases := map[string]struct {
		modifyOld func(*spark.SparkConnect)
		modifyNew func(*spark.SparkConnect)
		modifyWL  func(*kueue.Workload)
		missingWL bool
		field     string
	}{
		"start without Workload":               {modifyNew: unsuspend, missingWL: true, field: "spec.suspend"},
		"start with active matching admission": {modifyNew: unsuspend},
		"start without quota":                  {modifyNew: unsuspend, modifyWL: func(w *kueue.Workload) { w.Status.Conditions = w.Status.Conditions[1:] }, field: "spec.suspend"},
		"start with inactive admission":        {modifyNew: unsuspend, modifyWL: func(w *kueue.Workload) { w.Spec.Active = ptr.To(false) }, field: "spec.suspend"},
		"start with replaced owner":            {modifyNew: unsuspend, modifyWL: func(w *kueue.Workload) { w.OwnerReferences[0].UID = "old" }, field: "spec.suspend"},
		"start with different demand":          {modifyNew: func(c *spark.SparkConnect) { unsuspend(c); c.Spec.Executor.Instances = ptr.To[int32](3) }, field: "spec"},
		"running demand immutable": {modifyOld: func(c *spark.SparkConnect) { unsuspend(c); c.Status.State = spark.SparkConnectStateReady },
			modifyNew: func(c *spark.SparkConnect) { c.Spec.Executor.Instances = ptr.To[int32](3) }, field: "spec"},
		"suspended demand can change": {modifyNew: func(c *spark.SparkConnect) { c.Spec.Executor.Instances = ptr.To[int32](3) }},
		"queue removal rejected":      {modifyNew: func(c *spark.SparkConnect) { delete(c.Labels, jobconstants.QueueLabel) }, field: "metadata.labels"},
		"preemption opt-in immutable": {modifyNew: func(c *spark.SparkConnect) {
			c.Annotations[preemptibleAnnotation] = "true"
			c.Labels[jobconstants.WorkloadPriorityClassLabel] = "interactive"
		}, field: preemptibleAnnotation},
		"idle marker blocks start":                 {modifyOld: markIdle, modifyNew: unsuspend, field: "spec.suspend"},
		"idle resume waits for quota release":      {modifyOld: markIdle, modifyNew: clearIdle, modifyWL: func(w *kueue.Workload) { w.Spec.Active = ptr.To(false) }, field: idleSuspendedAnnotation},
		"idle resume waits for teardown":           {modifyOld: func(c *spark.SparkConnect) { markIdle(c); c.Status.State = spark.SparkConnectStateSuspending }, modifyNew: clearIdle, missingWL: true, field: idleSuspendedAnnotation},
		"idle resume requeues after quota release": {modifyOld: markIdle, modifyNew: clearIdle, modifyWL: func(w *kueue.Workload) { w.Spec.Active = ptr.To(false); w.Status = kueue.WorkloadStatus{} }},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			old := testConnect()
			if tc.modifyOld != nil {
				tc.modifyOld(old)
			}
			next := old.DeepCopy()
			tc.modifyNew(next)
			ps, err := buildPodSets(old)
			if err != nil {
				t.Fatal(err)
			}
			var objects []client.Object
			if !tc.missingWL {
				wl := testAdmission(old, ps)
				if tc.modifyWL != nil {
					tc.modifyWL(wl)
				}
				objects = append(objects, wl)
			}
			cl := utiltesting.NewClientBuilder().WithObjects(objects...).Build()
			w := &SparkConnectWebhook{client: cl, reader: cl, queues: &qcache.Manager{}}
			_, err = w.ValidateUpdate(t.Context(), old, next)
			wantErrorField(t, err, tc.field)
		})
	}
}

func TestSparkConnectDefaultSuspend(t *testing.T) {
	for _, queued := range []bool{false, true} {
		conn := testConnect()
		if !queued {
			conn.Labels = nil
		}
		conn.Spec.Suspend = nil
		cl := utiltesting.NewClientBuilder().Build()
		w := &SparkConnectWebhook{client: cl, queues: &qcache.Manager{}}
		if err := w.Default(t.Context(), conn); err != nil {
			t.Fatal(err)
		}
		if got := ptr.Deref(conn.Spec.Suspend, false); got != queued {
			t.Errorf("queued=%t, suspend=%t", queued, got)
		}
	}
}

func unsuspend(c *spark.SparkConnect) { c.Spec.Suspend = ptr.To(false) }
func markIdle(c *spark.SparkConnect)  { c.Annotations[idleSuspendedAnnotation] = "true" }
func clearIdle(c *spark.SparkConnect) { delete(c.Annotations, idleSuspendedAnnotation) }
func wantErrorField(t *testing.T, err error, field string) {
	t.Helper()
	if field == "" {
		if err != nil {
			t.Fatal(err)
		}
		return
	}
	if err == nil || !strings.Contains(err.Error(), field) {
		t.Errorf("error=%v, want field %s", err, field)
	}
}
