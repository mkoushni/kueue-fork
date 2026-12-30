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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	"sigs.k8s.io/kueue/pkg/constants"
	jobconstants "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	podconstants "sigs.k8s.io/kueue/pkg/controller/jobs/pod/constants"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/podset"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	"sigs.k8s.io/kueue/pkg/workload"
)

func testConnect() *spark.SparkConnect {
	cpu := resource.MustParse("500m")
	return &spark.SparkConnect{
		ObjectMeta: metav1.ObjectMeta{
			Name: "connect", Namespace: "test", UID: "connect-uid",
			Labels:      map[string]string{jobconstants.QueueLabel: "queue"},
			Annotations: map[string]string{idleTimeoutAnnotation: "15m"},
		},
		Spec: spark.SparkConnectSpec{
			Suspend: ptr.To(true), SparkVersion: "4.0.1",
			Server: spark.ServerSpec{SparkPodSpec: spark.SparkPodSpec{CoreRequest: &cpu, Memory: ptr.To("1g")}},
			Executor: spark.ExecutorSpec{
				SparkPodSpec: spark.SparkPodSpec{CoreRequest: &cpu, Memory: ptr.To("1g")}, Instances: ptr.To[int32](2),
			},
		},
		Status: spark.SparkConnectStatus{State: spark.SparkConnectStateSuspended},
	}
}

func testAdmission(conn *spark.SparkConnect, podSets []kueue.PodSet) *kueue.Workload {
	wl := &kueue.Workload{ObjectMeta: metav1.ObjectMeta{Name: workloadKey(conn).Name, Namespace: conn.Namespace,
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(conn, gvk)}},
		Spec: kueue.WorkloadSpec{QueueName: "queue", PodSets: podSets},
	}
	admit(wl)
	return wl
}

func admit(wl *kueue.Workload) {
	wl.Status.Admission = &kueue.Admission{ClusterQueue: "cluster-queue", PodSetAssignments: []kueue.PodSetAssignment{{Name: serverPodSetName}, {Name: executorPodSetName}}}
	wl.Status.Conditions = []metav1.Condition{
		{Type: kueue.WorkloadQuotaReserved, Status: metav1.ConditionTrue, Reason: "Test", LastTransitionTime: metav1.Now()},
		{Type: kueue.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Test", LastTransitionTime: metav1.Now()},
	}
}

func TestSparkConnectRunRestore(t *testing.T) {
	ctx := t.Context()
	conn := testConnect()
	conn.Spec.Server.Template = &corev1.PodTemplateSpec{Spec: corev1.PodSpec{NodeSelector: map[string]string{"existing": "server"}}}
	job := fromObject(conn)
	originals, err := job.PodSets(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := job.RunWithPodSetsInfo(ctx, nil, nil); err == nil {
		t.Fatal("expected malformed admission to fail")
	}
	infos := []podset.PodSetInfo{
		{Name: serverPodSetName, Labels: map[string]string{constants.PodSetLabel: serverPodSetName}, NodeSelector: map[string]string{"flavor": "server"}},
		{Name: executorPodSetName, Labels: map[string]string{constants.PodSetLabel: executorPodSetName}, NodeSelector: map[string]string{"flavor": "executor"}},
	}
	if err := job.RunWithPodSetsInfo(ctx, nil, infos); err != nil {
		t.Fatal(err)
	}
	if ptr.Deref(conn.Spec.Suspend, true) || job.IsSuspended() || !job.IsActive() {
		t.Fatal("start must clear spec.suspend even while C1 status still says Suspended")
	}
	for i, template := range []*corev1.PodTemplateSpec{conn.Spec.Server.Template, conn.Spec.Executor.Template} {
		if template.Labels[constants.PodSetLabel] != string(infos[i].Name) || template.Spec.NodeSelector["flavor"] != string(infos[i].Name) ||
			template.Annotations[parentUIDAnnotation] != string(conn.UID) || template.Annotations[podconstants.SuspendedByParentAnnotation] != FrameworkName {
			t.Errorf("pod set %s did not receive admission and ownership: %+v", infos[i].Name, template)
		}
		if template.Labels[podconstants.GroupNameLabel] != "" {
			t.Error("SparkConnect must not use a Pod Group")
		}
	}
	job.Suspend()
	if !job.RestorePodSetsInfo([]podset.PodSetInfo{podset.FromPodSet(&originals[0]), podset.FromPodSet(&originals[1])}) {
		t.Fatal("expected the injected assignments to be restored")
	}
	if conn.Spec.Server.Template.Spec.NodeSelector["existing"] != "server" || conn.Spec.Server.Template.Spec.NodeSelector["flavor"] != "" ||
		conn.Spec.Executor.Template.Annotations[parentUIDAnnotation] != "" || ptr.Deref(conn.Spec.Executor.Instances, 0) != 2 {
		t.Fatalf("restore must keep original demand and placement: %+v", conn.Spec)
	}
}

func TestSparkConnectWorkloadLifecycle(t *testing.T) {
	ctx, _ := utiltesting.ContextWithLog(t)
	conn := testConnect()
	key := client.ObjectKeyFromObject(conn)
	builder := utiltesting.NewClientBuilder(spark.AddToScheme).
		WithObjects(conn, utiltesting.MakeNamespace(conn.Namespace)).
		WithStatusSubresource(&kueue.Workload{}, &spark.SparkConnect{}).
		WithInterceptorFuncs(interceptor.Funcs{SubResourcePatch: utiltesting.TreatSSAAsStrategicMerge})
	indexer := utiltesting.AsIndexer(builder)
	if err := SetupIndexes(ctx, indexer); err != nil {
		t.Fatal(err)
	}
	cl := builder.Build()
	r, err := NewReconciler(ctx, cl, indexer, &utiltesting.EventRecorder{}, jobframework.WithCache(schdcache.New(cl)))
	if err != nil {
		t.Fatal(err)
	}
	recon := func() {
		t.Helper()
		if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
		if err := cl.Get(ctx, key, conn); err != nil {
			t.Fatal(err)
		}
	}
	getWL := func() *kueue.Workload {
		t.Helper()
		wl := &kueue.Workload{}
		if err := cl.Get(ctx, workloadKey(conn), wl); err != nil {
			t.Fatal(err)
		}
		return wl
	}
	list := func() {
		t.Helper()
		var wls kueue.WorkloadList
		if err := cl.List(ctx, &wls); err != nil {
			t.Fatal(err)
		}
		if len(wls.Items) != 1 {
			t.Fatalf("want one parent Workload, got %d", len(wls.Items))
		}
	}
	update := func(obj client.Object) {
		t.Helper()
		if err := cl.Update(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	status := func(obj client.Object) {
		t.Helper()
		if err := cl.Status().Update(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}

	recon()
	wl := getWL()
	list()
	if !metav1.IsControlledBy(wl, conn) || wl.Spec.QueueName != "queue" || len(wl.Spec.PodSets) != 2 || !ptr.Deref(conn.Spec.Suspend, false) {
		t.Fatalf("unexpected queued SparkConnect or Workload: %+v %+v", conn.Spec, wl.Spec)
	}
	admit(wl)
	status(wl)
	recon()
	if ptr.Deref(conn.Spec.Suspend, true) {
		t.Fatal("admitted SparkConnect stayed suspended")
	}
	conn.Status.State = spark.SparkConnectStateReady
	status(conn)

	conn.Annotations[idleSuspendedAnnotation] = "true"
	conn.Spec.Suspend = ptr.To(true)
	update(conn)
	conn.Status.State = spark.SparkConnectStateSuspending
	status(conn)
	recon()
	wl = getWL()
	if !workload.IsActive(wl) || !workload.HasQuotaReservation(wl) {
		t.Fatal("quota released before teardown")
	}

	conn.Status.State = spark.SparkConnectStateSuspended
	status(conn)
	recon()
	wl = getWL()
	if workload.IsActive(wl) || !ptr.Deref(conn.Spec.Suspend, false) || !workload.HasQuotaReservation(wl) {
		t.Fatal("inactive Workload restarted on the previous admission or quota changed before eviction")
	}
	wl.Status.Conditions = append(wl.Status.Conditions, metav1.Condition{Type: kueue.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: kueue.WorkloadDeactivated, LastTransitionTime: metav1.Now()})
	status(wl)
	recon()
	wl = getWL()
	if workload.HasQuotaReservation(wl) {
		t.Fatal("quota remained reserved after C1 teardown and Kueue eviction")
	}
	delete(conn.Annotations, idleSuspendedAnnotation)
	update(conn)
	recon()
	wl = getWL()
	if !workload.IsActive(wl) || !ptr.Deref(conn.Spec.Suspend, false) {
		t.Fatal("resume must requeue without starting on old admission")
	}
	admit(wl)
	status(wl)
	recon()
	if ptr.Deref(conn.Spec.Suspend, true) {
		t.Fatal("fresh admission did not resume SparkConnect")
	}
	list()
}

func TestSparkConnectActivationOwnership(t *testing.T) {
	conn := testConnect()
	wl := &kueue.Workload{Spec: kueue.WorkloadSpec{Active: ptr.To(false)}}
	job := fromObject(conn)
	if job.SyncWorkloadActivation(wl) || workload.IsActive(wl) {
		t.Fatal("C2 must leave a Workload deactivated by another controller alone")
	}
	conn.Annotations[idleSuspendedAnnotation] = "true"
	if job.SyncWorkloadActivation(wl) || wl.Annotations[idleSuspendedAnnotation] != "" {
		t.Fatal("C2 must not claim a Workload that was already deactivated")
	}
	wl = &kueue.Workload{}
	if !job.SyncWorkloadActivation(wl) || workload.IsActive(wl) || wl.Annotations[idleSuspendedAnnotation] != "true" {
		t.Fatal("a Workload recreated after idle teardown must start inactive")
	}
	delete(conn.Annotations, idleSuspendedAnnotation)
	if !job.SyncWorkloadActivation(wl) || !workload.IsActive(wl) || wl.Annotations[idleSuspendedAnnotation] != "" {
		t.Fatal("C2 should reactivate its own idle Workload and remove the marker")
	}
}

func TestSparkConnectReportsC1Status(t *testing.T) {
	for _, tc := range []struct {
		name                             string
		state                            spark.SparkConnectState
		suspended, active, ready, failed bool
	}{
		{name: "queued", state: spark.SparkConnectStateSuspended, suspended: true},
		{name: "cleaning up", state: spark.SparkConnectStateSuspending, active: true},
		{name: "starting", state: spark.SparkConnectStateResuming, active: true},
		{name: "ready", state: spark.SparkConnectStateReady, active: true, ready: true},
		{name: "failed", state: spark.SparkConnectStateFailed, failed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := testConnect()
			conn.Status.State = tc.state
			job := fromObject(conn)
			if got := job.IsSuspended(); got != tc.suspended {
				t.Errorf("IsSuspended=%t, want %t", got, tc.suspended)
			}
			if got := job.IsActive(); got != tc.active {
				t.Errorf("IsActive=%t, want %t", got, tc.active)
			}
			if got := job.PodsReady(t.Context(), nil); got != tc.ready {
				t.Errorf("PodsReady=%t, want %t", got, tc.ready)
			}
			if _, success, finished := job.Finished(t.Context()); success || finished != tc.failed {
				t.Errorf("Finished() success=%t finished=%t, want success=false and finished=%t", success, finished, tc.failed)
			}
		})
	}
}

func TestSparkConnectIntegrationGate(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		features.SetFeatureGateDuringTest(t, features.SparkConnectIntegration, enabled)
		ok, err := CanSupportIntegration()
		if ok != enabled || (err == nil) != enabled {
			t.Errorf("enabled=%t, supported=%t, err=%v", enabled, ok, err)
		}
	}
}

func TestSparkConnectCopiesExplicitPreemptionOptIn(t *testing.T) {
	conn := testConnect()
	conn.Annotations[preemptibleAnnotation] = "true"
	cl := utiltesting.NewClientBuilder(spark.AddToScheme).Build()
	wl, err := jobframework.ConstructWorkload(t.Context(), cl, fromObject(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	if wl.Annotations[preemptibleAnnotation] != "true" {
		t.Fatal("scheduler Workload is missing the job's preemption opt-in")
	}
}
